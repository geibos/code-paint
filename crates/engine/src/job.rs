use crate::placement::Placement;
use anyhow::{Context as _, Result, ensure};
use model::{BatchKey, Board, Challenge, ImageStatus, Outcome, Pixel, Snapshot, Work};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::{mem, time::Instant};
use storage::{Checkpoint, Mark, RepairProgress};

mod campaign;
mod images;

use campaign::Campaign;
pub use campaign::Maintenance;

const SLICES: u8 = 4;
const MAX_CONFLICTS: u8 = 3;
const MAX_REVOKED: u8 = 3;

type Change = (usize, Mark);
type RepairChange = (usize, RepairProgress);

#[derive(Clone, Copy)]
struct Portion {
    index: usize,
    work: Work,
}

impl Portion {
    fn cost(&self) -> u64 {
        u64::from(self.work.attempts).saturating_mul(u64::from(self.work.challenge.kib))
    }
}

struct Lease {
    node: String,
    portions: Vec<Portion>,
}

impl Lease {
    fn matches(&self, node: &str, replies: &[Outcome]) -> bool {
        self.node == node
            && self.portions.len() == replies.len()
            && self.portions.iter().zip(replies).all(|(portion, reply)| {
                portion.work.id == reply.id && portion.work.generation == reply.generation
            })
    }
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
    /// Coordinator-assigned route, retained even if the journal fails mid-flight.
    pub lane: model::PaintLane,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Route {
    #[default]
    Dormant,
    First,
    Rework,
    Restored,
}

impl Route {
    const fn lane(self) -> model::PaintLane {
        match self {
            Self::Rework | Self::Restored => model::PaintLane::Rework,
            Self::First | Self::Dormant => model::PaintLane::Initial,
        }
    }
}

#[derive(Default)]
struct Point {
    mark: Mark,
    route: Route,
    matching: bool,
    cooling: bool,
    confirmed: bool,
    slices: u8,
    conflicts: u8,
    revoked: u8,
}

impl Point {
    const fn exhausted(&self) -> bool {
        self.slices >= SLICES || self.conflicts >= MAX_CONFLICTS || self.revoked >= MAX_REVOKED
    }

    const fn budget(&self) -> Mark {
        if matches!(self.route, Route::Rework | Route::Restored) {
            return Mark::Rework {
                slices: self.slices,
                conflicts: self.conflicts,
                revoked: self.revoked,
            };
        }
        if self.slices == 0 && self.conflicts == 0 && self.revoked == 0 {
            return Mark::Open;
        }
        Mark::Budget {
            slices: self.slices,
            conflicts: self.conflicts,
            revoked: self.revoked,
        }
    }

    const fn reset_budget(&mut self, route: Route) {
        self.route = route;
        self.slices = 0;
        self.conflicts = 0;
        self.revoked = 0;
    }

    const fn terminal(&self) -> bool {
        matches!(self.mark, Mark::Accepted | Mark::Matched | Mark::Unresolved)
    }

    const fn load(&mut self, mark: Mark) -> Mark {
        match mark {
            Mark::Budget {
                slices,
                conflicts,
                revoked,
            }
            | Mark::Rework {
                slices,
                conflicts,
                revoked,
            } => self.load_budget(slices, conflicts, revoked),
            Mark::Open if self.exhausted() => Mark::Unresolved,
            Mark::Revisit => Mark::Open,
            Mark::Open | Mark::Matched | Mark::Pending | Mark::Accepted | Mark::Unresolved => mark,
        }
    }

    const fn load_budget(&mut self, slices: u8, conflicts: u8, revoked: u8) -> Mark {
        self.slices = slices;
        self.conflicts = conflicts;
        self.revoked = revoked;
        if self.exhausted() {
            Mark::Unresolved
        } else {
            Mark::Open
        }
    }

    fn reconcile(&mut self, mark: Mark) -> Mark {
        if matches!(mark, Mark::Rework { .. }) {
            self.route = Route::Restored;
        }
        let current = self.load(mark);
        if self.matching && matches!(current, Mark::Pending | Mark::Unresolved) {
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
    points: Vec<Point>,
    saved: Checkpoint,
    campaign: Campaign,
    positions: Placement,
    generation: u64,
    fetch_queue: VecDeque<usize>,
    deferred: BTreeSet<usize>,
    exhausted_slices: Vec<usize>,
    ready: VecDeque<Portion>,
    leased: BTreeMap<BatchKey, Lease>,
    next_id: u64,
    changes: Vec<Change>,
    paints: model::PaintLanes,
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
        campaign::restore(&mut job)?;
        Ok(job)
    }

    /// Per-image coverage for reviewing a checkpoint before authorizing a resume.
    #[must_use]
    pub fn preview(saved: &Checkpoint, marks: &[Mark], board: &Board) -> Vec<ImageStatus> {
        images::preview(saved, marks, board)
    }

    /// Advance the images after applying board updates. Set `refreshed` only
    /// when a requested full read and all edits received during it have merged.
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "The coordinator passes the feed's one-shot full refresh flag"
    )]
    pub fn maintain(&mut self, now: Instant, refreshed: bool) -> Maintenance {
        if refreshed {
            campaign::checked(self, now);
        }
        campaign::maintain(self, now)
    }

    /// Continue periodic board reads even when all work has drained.
    #[must_use]
    pub fn watching(&self) -> bool {
        self.campaign.watching()
    }

    fn empty(saved: Checkpoint, positions: Placement) -> Self {
        Self {
            points: Vec::with_capacity(saved.pixels.len()),
            saved,
            campaign: Campaign::default(),
            positions,
            generation: rand::random(),
            fetch_queue: VecDeque::new(),
            deferred: BTreeSet::new(),
            exhausted_slices: Vec::new(),
            ready: VecDeque::new(),
            leased: BTreeMap::new(),
            next_id: 0,
            changes: Vec::new(),
            paints: model::PaintLanes::default(),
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
        let mut current = point.reconcile(mark);
        // Queued and paused images may change before their first visit.
        if current == Mark::Open && matching && self.saved.images.is_empty() {
            current = Mark::Matched;
        }
        self.points.push(point);
        self.restore_mark(index, mark, current);
        Ok(())
    }

    fn restore_mark(&mut self, index: usize, mark: Mark, current: Mark) {
        if current != Mark::Open {
            let _ = self.update_mark(index, current);
            if current != mark {
                self.changes.push((index, current));
            }
            return;
        }
        if self.saved.images.is_empty() {
            self.fetch_queue.push_back(index);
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
    /// Current route of a target awaiting pricing or publication.
    #[must_use]
    pub fn paint_lane(&self, index: usize) -> Option<model::PaintLane> {
        self.points.get(index).map(|point| point.route.lane())
    }
    /// Confirmed responses, including subsequent corrections during this run.
    #[must_use]
    pub const fn accepted(&self) -> usize {
        self.accepted.saturating_add(self.campaign.prior_receipts())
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
    /// Points in active batches that may return a solution or need another slice.
    #[must_use]
    pub fn leased(&self) -> usize {
        self.leased.values().map(|lease| lease.portions.len()).sum()
    }

    /// Targets eligible to check for a match or send for pricing now.
    #[must_use]
    pub fn unpriced(&self) -> usize {
        self.fetch_queue
            .len()
            .saturating_add(self.campaign.unpriced())
    }

    /// Prepared work not yet assigned.
    #[must_use]
    pub fn available(&self) -> usize {
        self.ready.len()
    }
    /// Worst-case cost (attempts × KiB) of the next indivisible slice.
    /// A reserve can wait if this would overrun the active worker's deadline.
    #[must_use]
    pub fn next_cost(&self) -> Option<u64> {
        self.ready.front().map(Portion::cost)
    }

    /// Rejected writes awaiting a confirmed board and replay of queued updates.
    #[must_use]
    pub fn deferred(&self) -> usize {
        self.deferred.len()
    }

    /// Whether waiting for the next refresh would stall the entire remaining pass.
    #[must_use]
    pub fn only_deferred(&self) -> bool {
        let remaining = self.campaign.active().unwrap_or_else(|| self.remaining());
        !self.deferred.is_empty() && self.deferred() == remaining
    }

    /// No work remains except explicit retries.
    #[must_use]
    pub const fn complete(&self) -> bool {
        self.remaining() == 0
    }

    const fn remaining(&self) -> usize {
        self.points
            .len()
            .saturating_sub(self.passed().saturating_add(self.unresolved))
    }

    const fn passed(&self) -> usize {
        self.matched.saturating_add(self.accepted)
    }
    /// Carry forward observed receipts when reconnecting within an active pass.
    /// They cannot be reconstructed from the last mark of each pixel.
    pub const fn continue_pass(&mut self, paints: model::PaintLanes) {
        self.paints = paints;
    }

    /// Copy only counters needed by the terminal.
    pub fn report(&self, view: &mut Snapshot) {
        view.total = self.points.len();
        view.passed = self.passed();
        view.matched = self.matched;
        view.accepted = self.accepted();
        view.pass_paints = Some(self.paints);
        view.unpriced = model::PaintLanes {
            initial: self.fetch_queue.len(),
            rework: self.campaign.unpriced(),
        };
        view.generation = self.generation;
        self.campaign.report(&mut view.images);
        view.on_board = self.on_board;
        view.unresolved = self.unresolved;
        view.queued = self
            .unpriced()
            .saturating_add(self.available())
            .saturating_add(self.deferred());
    }

    /// Update live coverage and reopen a changed target only for active defense.
    pub fn observe(&mut self, pixel: Pixel) {
        if let Some(index) = self.positions.get(pixel) {
            self.update_coverage(index, pixel);
        }
    }

    fn update_coverage(&mut self, index: usize, pixel: Pixel) {
        let matched = self.pixel(index) == Some(pixel);
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        if point.matching == matched {
            return;
        }
        point.matching = matched;
        self.campaign.observe(index, point);
        if !matched {
            self.on_board = self.on_board.saturating_sub(1);
            campaign::protect(self, index);
            return;
        }
        self.on_board = self.on_board.saturating_add(1);
        if point.mark == Mark::Open && !self.deferred.contains(&index) {
            self.retire_ready(index);
        }
    }

    // Remove a priced match before the scheduler divides the backlog into shares.
    // Leased and in-flight points are reconciled by their own completion paths.
    fn retire_ready(&mut self, index: usize) {
        if let Some(position) = self.ready.iter().position(|portion| portion.index == index) {
            let _ = self.ready.remove(position);
            self.transition(index, Mark::Matched);
        }
    }

    /// Skip stale work and retire matches only when the point is eligible.
    pub fn skip_matching(&mut self, index: usize) -> bool {
        let Some(point) = self.points.get(index) else {
            return true;
        };
        if point.mark != Mark::Open
            || self.deferred.contains(&index)
            || (!self.saved.images.is_empty() && point.route == Route::Dormant)
        {
            return true;
        }
        if !point.matching {
            return false;
        }
        self.transition(index, Mark::Matched);
        true
    }
    /// Examine at most `limit` targets. A concurrent match needs a journal slot
    /// instead of a price, so it consumes the same admission budget.
    pub fn fetch(&mut self, limit: usize) -> Vec<usize> {
        let mut batch = Vec::new();
        for _ in 0..limit {
            let Some(index) = self.campaign.pop(&mut self.fetch_queue) else {
                break;
            };
            if !self.skip_matching(index) {
                campaign::cool(self, index);
                batch.push(index);
            }
        }
        batch
    }
    /// Stage a priced pixel for the next available computing device.
    pub fn offer(&mut self, index: usize, challenge: Challenge) {
        if self.skip_matching(index) {
            return;
        }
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
        let count = limit.min(64).min(self.available());
        let mut portions = Vec::with_capacity(count);
        while portions.len() < count {
            let Some(portion) = self.next_portion(&mut budget, portions.len()) else {
                break;
            };
            portions.push(portion);
        }
        let Some(first) = portions.first() else {
            return Vec::new();
        };
        let key = BatchKey::from(&first.work);
        let batch = portions.iter().map(|portion| portion.work).collect();
        let lease = Lease {
            node: node.to_owned(),
            portions,
        };
        let _ = self.leased.insert(key, lease);
        batch
    }

    fn next_portion(&mut self, budget: &mut u64, assigned: usize) -> Option<Portion> {
        while let Some(mut portion) = self.ready.pop_front() {
            let cost = portion.cost();
            if assigned > 0 && cost > *budget {
                self.ready.push_front(portion);
                break;
            }
            if self.charge_slice(portion.index) {
                // Never recycle IDs, even for unsent offers: delivery failures can arrive late.
                self.next_id = self.next_id.saturating_add(1);
                portion.work.id = self.next_id;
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
            for portion in lease.portions.drain(..) {
                self.reclaim(portion);
            }
            false
        });
        self.leased = leased;
    }

    fn take_batch(&mut self, node: &str, key: BatchKey) -> Option<Lease> {
        if key.generation != self.generation || self.leased.get(&key)?.node != node {
            return None;
        }
        self.leased.remove(&key)
    }

    /// Reclaim just the failed batch, leaving this node's other work untouched.
    pub fn revoke_batch(&mut self, node: &str, key: BatchKey) {
        if let Some(lease) = self.take_batch(node, key) {
            for portion in lease.portions {
                self.reclaim(portion);
            }
        }
    }

    /// Refund only an offer the local dispatcher knows was never delivered.
    /// A negative reply from the worker instead spends the revocation budget.
    pub fn undelivered(&mut self, node: &str, key: BatchKey) {
        let Some(lease) = self.take_batch(node, key) else {
            return;
        };
        for portion in lease.portions {
            let index = portion.index;
            if self.skip_matching(index) {
                continue;
            }
            let Some(point) = self.points.get_mut(index) else {
                continue;
            };
            if point.mark == Mark::Open {
                point.slices = point.slices.saturating_sub(1);
                // The charge may already have reached the journal, even on a first attempt.
                self.changes.push((index, point.budget()));
                self.ready.push_back(portion);
            }
        }
    }

    fn reclaim(&mut self, portion: Portion) {
        let index = portion.index;
        if self.skip_matching(index) {
            return;
        }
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

    /// Accept only a full, ordered response to a single active lease. A reply
    /// without solutions still consumes that lease, but never its sibling.
    #[must_use]
    pub fn resolve_batch(
        &mut self,
        node: &str,
        replies: &[Outcome],
        mut verify: impl FnMut(Solution),
    ) -> bool {
        let Some(key) = replies.first().map(BatchKey::from) else {
            return false;
        };
        if key.generation != self.generation
            || !self
                .leased
                .get(&key)
                .is_some_and(|lease| lease.matches(node, replies))
        {
            return false;
        }
        let Some(lease) = self.leased.remove(&key) else {
            return false;
        };
        for (portion, &reply) in lease.portions.into_iter().zip(replies) {
            if let Some(solution) = self.resolve(portion, reply) {
                verify(solution);
            }
        }
        true
    }

    fn resolve(&mut self, portion: Portion, reply: Outcome) -> Option<Solution> {
        let work = portion.work;
        let index = portion.index;
        if self.skip_matching(index) {
            return None;
        }
        if let Some(nonce) = reply.nonce
            && (work.start..work.start.saturating_add(u64::from(work.attempts))).contains(&nonce)
        {
            return Some(Solution {
                index,
                work,
                nonce,
                lane: self.paint_lane(index)?,
            });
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
            // A final slice may complete before a snapshot and its WS edits are merged.
            self.exhausted_slices.push(index);
            self.transition(index, Mark::Unresolved);
        }
    }

    /// Charge a rejected POST once and quarantine the point until reconciliation.
    pub fn conflict(&mut self, index: usize) {
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        if point.mark != Mark::Pending {
            return;
        }
        point.conflicts = point.conflicts.saturating_add(1);
        if !point.exhausted() {
            let _ = self.deferred.insert(index);
        }
        // Persist the budget, not the quarantine: restore already reads a fresh board.
        self.transition(index, Mark::Open);
    }

    /// Retire final slices matching the merged board without releasing HTTP 409 conflicts.
    pub fn reconcile_exhausted(&mut self) {
        for index in mem::take(&mut self.exhausted_slices) {
            if self
                .points
                .get(index)
                .is_some_and(|point| point.mark == Mark::Unresolved && point.matching)
            {
                self.transition(index, Mark::Matched);
            }
        }
    }

    /// Release exactly one conflict covered by a fresh observation. Later
    /// conflicts remain quarantined until a read started after their rejection.
    pub fn release_conflict(&mut self, index: usize) {
        if self.deferred.remove(&index) && !self.skip_matching(index) {
            self.enqueue(index);
        }
    }

    fn enqueue(&mut self, index: usize) {
        if self
            .points
            .get(index)
            .is_some_and(|point| point.route == Route::Rework)
        {
            self.campaign.push(index);
        } else {
            self.fetch_queue.push_back(index);
        }
    }

    /// Update pass counters and stage the journal transition for the next transaction.
    pub fn transition(&mut self, index: usize, next: Mark) {
        let Some(point) = self.points.get_mut(index) else {
            return;
        };
        // A terminal mark retires the route. Checkpoint replay bypasses transition.
        let route = point.route;
        let current = point.load(next);
        let record = if current == Mark::Open {
            point.budget()
        } else {
            current
        };
        let changed = self.update_mark(index, current);
        if changed && current == Mark::Accepted {
            self.paints.record(route.lane());
        }
        if changed || matches!(record, Mark::Budget { .. } | Mark::Rework { .. }) {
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
        self.campaign.record(index, point, old);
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
            Mark::Open | Mark::Revisit | Mark::Budget { .. } | Mark::Rework { .. } => None,
            Mark::Accepted => Some(&mut self.accepted),
            Mark::Matched => Some(&mut self.matched),
            Mark::Unresolved => Some(&mut self.unresolved),
            Mark::Pending => Some(&mut self.pending),
        }
    }

    /// Mark an intent pending after its transaction committed, without journaling it again.
    pub fn intent_logged(&mut self, index: usize) {
        let _ = self.update_mark(index, Mark::Pending);
    }

    /// The POST did not start. Release the pending receipt counter for resync
    /// while the outbox retains the approved solution and its durable intent.
    pub fn defer_intent(&mut self, index: usize) {
        if self
            .points
            .get(index)
            .is_some_and(|point| point.mark == Mark::Pending)
        {
            let _ = self.update_mark(index, Mark::Open);
        }
    }

    /// A lost POST was checked against a fresh read and subsequent WS edits.
    /// This read already authorizes an active defender to correct the miss.
    pub fn confirm_miss(&mut self, index: usize) {
        if !self.skip_matching(index) {
            self.transition(index, Mark::Unresolved);
            campaign::confirm_miss(self, index);
        }
    }

    /// Number of pixel and image transitions awaiting handoff to the journal.
    #[must_use]
    pub fn dirty(&self) -> usize {
        self.changes.len().saturating_add(self.campaign.dirty())
    }

    /// Drain changed image states. Persist in the same transaction as `changes`,
    /// including when a full-board confirmation changed no pixel marks.
    #[must_use]
    pub fn repair_updates(&mut self) -> Vec<RepairChange> {
        self.campaign.updates()
    }

    /// Take journal changes. Failure to persist them is fatal to this run.
    pub fn changes(&mut self) -> Vec<Change> {
        mem::take(&mut self.changes)
    }
    /// User-initiated pass over unresolved points only.
    pub fn retry(&mut self) {
        self.exhausted_slices.clear();
        self.generation = rand::random();
        self.paints = model::PaintLanes::default();
        self.next_id = 0;
        for index in 0..self.points.len() {
            let Some(point) = self
                .points
                .get_mut(index)
                .filter(|point| point.mark == Mark::Unresolved)
            else {
                continue;
            };
            point.reset_budget(Route::Dormant);
            self.transition(index, Mark::Open);
            if self.saved.images.is_empty() {
                self.fetch_queue.push_back(index);
            }
        }
        campaign::restart(self);
    }
}
