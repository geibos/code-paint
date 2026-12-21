use crate::placement::Placement;
use anyhow::{Context as _, Result, ensure};
use model::{Board, Challenge, Outcome, Pixel, Snapshot, Work};
use std::collections::{BTreeMap, VecDeque};
use std::mem;
use storage::{Checkpoint, Mark};

const SLICES: u8 = 4;
const MAX_CONFLICTS: u8 = 3;
const MAX_REVOKED: u8 = 3;

type Change = (usize, Mark);

#[derive(Clone, Copy)]
struct Portion {
    index: usize,
    work: Work,
}

struct Lease {
    node: String,
    portion: Portion,
}

/// Untrusted candidate for local verification before logging write intent.
#[derive(Clone, Copy, Debug)]
pub struct Solution {
    /// Index in the immutable target list.
    pub index: usize,
    /// Original work, never taken from the response.
    pub work: Work,
    /// Candidate returned by the assigned node.
    pub nonce: u64,
}

#[derive(Default)]
struct Point {
    mark: Mark,
    matching: bool,
    slices: u8,
    conflicts: u8,
    revoked: u8,
}

impl Point {
    const fn exhausted(&self) -> bool {
        self.slices >= SLICES || self.conflicts >= MAX_CONFLICTS || self.revoked >= MAX_REVOKED
    }

    const fn budget(&self) -> Mark {
        if self.slices == 0 && self.conflicts == 0 && self.revoked == 0 {
            return Mark::Open;
        }
        Mark::Budget {
            slices: self.slices,
            conflicts: self.conflicts,
            revoked: self.revoked,
        }
    }

    const fn load(&mut self, mark: Mark) -> Mark {
        if let Mark::Budget {
            slices,
            conflicts,
            revoked,
        } = mark
        {
            self.slices = slices;
            self.conflicts = conflicts;
            self.revoked = revoked;
        }
        if !matches!(mark, Mark::Open | Mark::Budget { .. }) {
            return mark;
        }
        if self.exhausted() {
            Mark::Unresolved
        } else {
            Mark::Open
        }
    }

    fn reconcile(&mut self, mark: Mark) -> Mark {
        let current = self.load(mark);
        if self.matching && matches!(current, Mark::Open | Mark::Pending | Mark::Unresolved) {
            return Mark::Matched;
        }
        if current == Mark::Pending {
            return Mark::Unresolved;
        }
        current
    }
}

/// One coordinator's state, independent of HTTP and the worker transport.
pub struct Job {
    saved: Checkpoint,
    points: Vec<Point>,
    positions: Placement,
    generation: u64,
    fetch_queue: VecDeque<usize>,
    ready: VecDeque<Portion>,
    leased: BTreeMap<u64, Lease>,
    changes: Vec<Change>,
    accepted: usize,
    matched: usize,
    on_board: usize,
    unresolved: usize,
    pending: usize,
}

impl Job {
    /// Reconstruct only the unfinished work and reconcile ambiguous writes.
    ///
    /// # Errors
    /// Rejects checkpoints referring to another board or invalid targets.
    pub fn restore(saved: Checkpoint, marks: Vec<Mark>, board: &Board) -> Result<Self> {
        ensure!(
            saved.board_size == (board.width, board.height),
            "Canvas dimensions changed"
        );
        ensure!(
            marks.len() == saved.pixels.len(),
            "Checkpoint length mismatch"
        );
        let positions = Placement::new(&saved.pixels, board)?;
        let mut job = Self::empty(saved, positions);
        for (index, mark) in marks.into_iter().enumerate() {
            job.restore_point(index, mark, board)?;
        }
        Ok(job)
    }

    fn empty(saved: Checkpoint, positions: Placement) -> Self {
        let capacity = saved.pixels.len();
        Self {
            saved,
            points: Vec::with_capacity(capacity),
            positions,
            generation: rand::random(),
            fetch_queue: VecDeque::new(),
            ready: VecDeque::new(),
            leased: BTreeMap::new(),
            changes: Vec::new(),
            accepted: 0,
            matched: 0,
            on_board: 0,
            unresolved: 0,
            pending: 0,
        }
    }

    fn restore_point(&mut self, index: usize, mark: Mark, board: &Board) -> Result<()> {
        let pixel = self.pixel(index).context("Missing checkpoint pixel")?;
        self.positions.insert(pixel, index)?;
        let matching = board.matches(pixel);
        self.on_board = self.on_board.saturating_add(usize::from(matching));
        let mut point = Point {
            matching,
            ..Point::default()
        };
        let current = point.reconcile(mark);
        self.points.push(point);
        self.restore_mark(index, mark, current);
        Ok(())
    }

    fn restore_mark(&mut self, index: usize, mark: Mark, current: Mark) {
        if current == Mark::Open {
            self.fetch_queue.push_back(index);
        } else {
            let _ = self.update_mark(index, current);
            if current != mark {
                self.changes.push((index, current));
            }
        }
    }

    /// Identity used to discard replies from earlier passes.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }
    /// Current immutable target.
    #[must_use]
    pub const fn saved(&self) -> &Checkpoint {
        &self.saved
    }
    /// Pixel identified by the local index.
    #[must_use]
    pub fn pixel(&self, index: usize) -> Option<Pixel> {
        self.saved.pixels.get(index).copied()
    }
    /// Number with confirmed server responses.
    #[must_use]
    pub const fn accepted(&self) -> usize {
        self.accepted
    }
    /// Number that currently match, regardless of who painted them.
    #[must_use]
    pub const fn on_board(&self) -> usize {
        self.on_board
    }
    /// Number remaining for optional operator retry.
    #[must_use]
    pub const fn unresolved(&self) -> usize {
        self.unresolved
    }
    /// Outstanding, possibly already submitted writes.
    #[must_use]
    pub const fn pending(&self) -> usize {
        self.pending
    }
    /// Number of active leases across all local and remote workers.
    #[must_use]
    pub fn leased(&self) -> usize {
        self.leased.len()
    }

    /// Prepared work not yet assigned.
    #[must_use]
    pub fn available(&self) -> usize {
        self.ready.len()
    }
    /// No work remains except explicit retries.
    #[must_use]
    pub const fn complete(&self) -> bool {
        self.passed().saturating_add(self.unresolved) == self.points.len()
    }

    const fn passed(&self) -> usize {
        self.matched.saturating_add(self.accepted)
    }
    /// Copy only counters needed by the terminal.
    pub fn report(&self, view: &mut Snapshot) {
        view.total = self.points.len();
        view.passed = self.passed();
        view.matched = self.matched;
        view.accepted = self.accepted;
        view.on_board = self.on_board;
        view.unresolved = self.unresolved;
        view.queued = self.fetch_queue.len().saturating_add(self.ready.len());
    }

    /// Update the visible board without undoing a successful pass.
    pub fn observe(&mut self, pixel: Pixel) {
        let Some(index) = self.positions.get(pixel) else {
            return;
        };
        let matched = self.pixel(index) == Some(pixel);
        if let Some(point) = self.points.get_mut(index)
            && point.matching != matched
        {
            point.matching = matched;
            self.on_board = if matched {
                self.on_board.saturating_add(1)
            } else {
                self.on_board.saturating_sub(1)
            };
        }
    }
    /// Whether to skip work that already matches on the current snapshot.
    pub fn skip_matching(&mut self, index: usize) -> bool {
        let matched = self
            .points
            .get(index)
            .is_some_and(|point| point.matching && point.mark == Mark::Open);
        if matched {
            self.transition(index, Mark::Matched);
        }
        matched
    }
    /// Return at most `limit` indices awaiting a price from Canvas.
    pub fn fetch(&mut self, limit: usize) -> Vec<usize> {
        let mut batch = Vec::new();
        while batch.len() < limit {
            let Some(index) = self.fetch_queue.pop_front() else {
                break;
            };
            if !self.skip_matching(index) {
                batch.push(index);
            }
        }
        batch
    }
    /// Stage a priced pixel for the next available computing device.
    pub fn offer(&mut self, index: usize, challenge: Challenge) {
        let Some(pixel) = self.pixel(index) else {
            return;
        };
        let work = Work {
            generation: self.generation,
            id: 0,
            pixel,
            challenge,
            start: rand::random::<u64>() >> 2,
            attempts: 1_u32 << challenge.bits.clamp(6, 10),
        };
        self.ready.push_back(Portion { index, work });
    }
    /// Give each new lease a fresh identity, including after disconnection.
    pub fn assign(&mut self, node: &str, limit: usize) -> Vec<Work> {
        self.assign_within(node, limit, u64::MAX)
    }

    /// Limit a batch by the sum of attempts × KiB across its actual slices.
    /// A single indivisible slice may exceed the estimate, never the lease deadline.
    pub fn assign_within(&mut self, node: &str, limit: usize, mut budget: u64) -> Vec<Work> {
        let mut batch = Vec::new();
        while batch.len() < limit.min(64) {
            let Some(mut portion) = self.next_portion(&mut budget, batch.len()) else {
                break;
            };
            portion.work.id = rand::random();
            let _ = self.leased.insert(
                portion.work.id,
                Lease {
                    node: node.to_owned(),
                    portion,
                },
            );
            batch.push(portion.work);
        }
        batch
    }

    fn next_portion(&mut self, budget: &mut u64, assigned: usize) -> Option<Portion> {
        while let Some(portion) = self.ready.pop_front() {
            if self.skip_matching(portion.index) {
                continue;
            }
            let cost = u64::from(portion.work.attempts)
                .saturating_mul(u64::from(portion.work.challenge.kib));
            if assigned > 0 && cost > *budget {
                self.ready.push_front(portion);
                break;
            }
            if self.charge_slice(portion.index) {
                *budget = budget.saturating_sub(cost);
                return Some(portion);
            }
        }
        None
    }

    // Charge on dispatch: a pause or disconnect may prevent any reply.
    fn charge_slice(&mut self, index: usize) -> bool {
        let Some(point) = self.points.get_mut(index) else {
            return false;
        };
        if point.mark != Mark::Open || point.exhausted() {
            return false;
        }
        point.slices = point.slices.saturating_add(1);
        self.changes.push((index, point.budget()));
        true
    }

    /// Expire outstanding work, reissuing it only within the disconnection budget.
    pub fn revoke(&mut self, node: &str) {
        let mut leased = mem::take(&mut self.leased);
        leased.retain(|_, lease| {
            if lease.node != node {
                return true;
            }
            self.reclaim(lease.portion);
            false
        });
        self.leased = leased;
    }

    fn reclaim(&mut self, portion: Portion) {
        let index = portion.index;
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        point.revoked = point.revoked.saturating_add(1);
        if point.exhausted() {
            self.transition(index, Mark::Unresolved);
        } else {
            self.changes.push((index, point.budget()));
            self.ready.push_back(portion);
        }
    }

    /// Check the current generation, lease ID and owner without consuming the lease.
    #[must_use]
    pub fn owns(&self, node: &str, reply: &Outcome) -> bool {
        reply.generation == self.generation
            && self
                .leased
                .get(&reply.id)
                .is_some_and(|lease| lease.node == node)
    }

    /// Accept at most one response per active lease. Verification follows in the coordinator.
    pub fn resolve(&mut self, node: &str, reply: Outcome) -> Option<Solution> {
        if !self.owns(node, &reply) {
            return None;
        }
        let portion = self.leased.remove(&reply.id)?.portion;
        let work = portion.work;
        let index = portion.index;
        if self.skip_matching(index) {
            return None;
        }
        if let Some(nonce) = reply.nonce
            && (work.start..work.start.saturating_add(u64::from(work.attempts))).contains(&nonce)
        {
            return Some(Solution { index, work, nonce });
        }
        self.finish_slice(portion, reply);
        None
    }

    fn finish_slice(&mut self, mut portion: Portion, reply: Outcome) {
        let index = portion.index;
        let Some(point) = self.points.get(index) else {
            return;
        };
        let work = &mut portion.work;
        if !point.exhausted()
            && reply.hashes == work.attempts
            && reply.nonce.is_none()
            && let Some(next) = work.start.checked_add(u64::from(work.attempts))
        {
            work.start = next;
            self.ready.push_back(portion);
        } else {
            self.transition(index, Mark::Unresolved);
        }
    }
    /// Re-price an explicit conflict, subject to a finite per-pixel budget.
    pub fn conflict(&mut self, index: usize) {
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        point.conflicts = point.conflicts.saturating_add(1);
        if !point.exhausted() {
            self.fetch_queue.push_back(index);
        }
        self.transition(index, Mark::Open);
    }
    /// Update pass counters and stage the journal transition for the next transaction.
    pub fn transition(&mut self, index: usize, next: Mark) {
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        let current = point.load(next);
        let record = if current == Mark::Open {
            point.budget()
        } else {
            current
        };
        if self.update_mark(index, current) || matches!(record, Mark::Budget { .. }) {
            self.changes.push((index, record));
        }
    }

    fn update_mark(&mut self, index: usize, next: Mark) -> bool {
        let Some(point) = self.points.get_mut(index) else {
            return false;
        };
        let old = mem::replace(&mut point.mark, next);
        if old == next {
            return false;
        }
        if let Some(count) = self.counter(old) {
            *count = count.saturating_sub(1);
        }
        if let Some(count) = self.counter(next) {
            *count = count.saturating_add(1);
        }
        true
    }

    const fn counter(&mut self, mark: Mark) -> Option<&mut usize> {
        match mark {
            Mark::Open | Mark::Budget { .. } => None,
            Mark::Accepted => Some(&mut self.accepted),
            Mark::Matched => Some(&mut self.matched),
            Mark::Unresolved => Some(&mut self.unresolved),
            Mark::Pending => Some(&mut self.pending),
        }
    }

    /// Take journal changes. Failure to persist them is fatal to this run.
    pub fn changes(&mut self) -> Vec<Change> {
        mem::take(&mut self.changes)
    }
    /// User-initiated pass over unresolved points only.
    pub fn retry(&mut self) {
        self.generation = rand::random();
        for index in 0..self.points.len() {
            if let Some(point) = self.points.get_mut(index)
                && point.mark == Mark::Unresolved
            {
                point.slices = 0;
                point.conflicts = 0;
                point.revoked = 0;
                self.transition(index, Mark::Open);
                self.fetch_queue.push_back(index);
            }
        }
    }
}
