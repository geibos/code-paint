use super::{
    Job, Point, RepairChange, Route,
    images::{Image, Owners},
};
use anyhow::Result;
use model::{ImageState, ImageStatus};
use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use storage::{Mark, RepairProgress};

// One fresh read can reconcile many failures. A contested coordinate must
// not consume the whole budget, even when the server answers immediately.
const CHECK_INTERVAL: Duration = Duration::from_secs(3);
const DEFENSE_INTERVAL: Duration = Duration::from_secs(2);

type Cooldown = (Instant, usize);
type Visit = fn(&mut Job, usize, usize);

/// Coordinator action after merging the latest canvas updates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Maintenance {
    /// Continue the existing bounded pricing, compute and submission pipeline.
    Working,
    /// Start a new authoritative read and merge subsequent live edits.
    Check,
    /// Keep the feed, periodic snapshots and maintenance clock alive.
    Watch,
    /// All finite passes finished, possibly with unresolved targets.
    Done,
}

// A background read cannot verify work that completed while it was in flight.
struct Check {
    images: Vec<usize>,
    misses: BTreeSet<usize>,
}

#[derive(Default)]
pub(super) struct Campaign {
    images: Vec<Image>,
    owners: Owners,
    active: usize,
    prior_receipts: usize,
    // Image IDs, one per nonempty correction queue, in round-robin order.
    repairs: VecDeque<usize>,
    queued: usize,
    last_repair: bool,
    receipts: Vec<usize>,
    review: BTreeSet<usize>,
    clock: Option<Instant>,
    cooling: VecDeque<Cooldown>,
    checking: Option<Check>,
    checked: Option<Instant>,
    progress: BTreeMap<usize, RepairProgress>,
}

impl Campaign {
    pub(super) fn dirty(&self) -> usize {
        self.progress.len()
    }

    pub(super) fn updates(&mut self) -> Vec<RepairChange> {
        mem::take(&mut self.progress).into_iter().collect()
    }

    fn check_due(&self, now: Instant) -> bool {
        self.checking.is_none()
            && self
                .checked
                .is_none_or(|last| now.saturating_duration_since(last) >= CHECK_INTERVAL)
    }

    fn begin_check(&mut self, now: Instant) -> bool {
        if !self.check_due(now) {
            return false;
        }
        let images: Vec<_> = self
            .images
            .iter()
            .enumerate()
            .filter(|(_, image)| image.status().state == ImageState::Checking)
            .map(|(owner, _)| owner)
            .collect();
        if images.is_empty() && self.review.is_empty() {
            return false;
        }
        self.checking = Some(Check {
            images,
            misses: mem::take(&mut self.review),
        });
        true
    }

    pub(super) const fn prior_receipts(&self) -> usize {
        self.prior_receipts
    }

    pub(super) fn active(&self) -> Option<usize> {
        (!self.images.is_empty()).then_some(self.active)
    }

    pub(super) fn watching(&self) -> bool {
        self.images.iter().any(|image| {
            !matches!(
                image.status().state,
                ImageState::Finished | ImageState::Incomplete
            )
        })
    }

    pub(super) fn report(&self, statuses: &mut Vec<ImageStatus>) {
        statuses.resize_with(self.images.len(), ImageStatus::default);
        for (status, image) in statuses.iter_mut().zip(&self.images) {
            let source = image.status();
            status.name.clone_from(&source.name);
            status.mode = source.mode;
            status.state = source.state;
            status.total = source.total;
            status.matching = source.matching;
            status.unresolved = source.unresolved;
        }
    }

    pub(super) const fn unpriced(&self) -> usize {
        self.queued
    }

    pub(super) fn push(&mut self, index: usize) {
        for owner in self.owners.get(index) {
            let Some(image) = self
                .images
                .get_mut(owner)
                .filter(|image| image.maintaining())
            else {
                continue;
            };
            let queue = image.corrections();
            if queue.is_empty() {
                self.repairs.push_back(owner);
            }
            queue.push_back(index);
            self.queued = self.queued.saturating_add(1);
            break;
        }
    }

    // Alternate even for successive single-slot admissions. If either lane
    // empties the other can borrow its entire share of the existing window.
    pub(super) fn pop(&mut self, first: &mut VecDeque<usize>) -> Option<usize> {
        if !self.repairs.is_empty() && (!self.last_repair || first.is_empty()) {
            self.last_repair = true;
            let owner = self.repairs.pop_front()?;
            let queue = self.images.get_mut(owner)?.corrections();
            let index = queue.pop_front()?;
            if !queue.is_empty() {
                self.repairs.push_back(owner);
            }
            self.queued = self.queued.saturating_sub(1);
            return Some(index);
        }
        self.last_repair = false;
        first.pop_front()
    }

    fn defending(&self, index: usize) -> bool {
        self.owners
            .get(index)
            .any(|owner| self.images.get(owner).is_some_and(Image::defending))
    }

    pub(super) fn observe(&mut self, index: usize, point: &Point) {
        for owner in self.owners.get(index) {
            if let Some(image) = self.images.get_mut(owner) {
                image.observe(point);
            }
        }
    }

    pub(super) fn record(&mut self, index: usize, point: &mut Point, old: Mark) {
        if self.images.is_empty() {
            return;
        }
        for owner in self.owners.get(index) {
            if let Some(image) = self.images.get_mut(owner) {
                image.record(index, point, old);
            }
        }
        if old == Mark::Accepted {
            self.prior_receipts = self.prior_receipts.saturating_add(1);
        }
        if old == Mark::Unresolved {
            point.confirmed = false;
            let _ = self.review.remove(&index);
            if let Some(check) = &mut self.checking {
                let _ = check.misses.remove(&index);
            }
        }
        self.retire(index, point);
    }

    fn retire(&mut self, index: usize, point: &mut Point) {
        if point.mark == Mark::Unresolved && self.defending(index) {
            let _ = self.review.insert(index);
        }
        if point.terminal() {
            if matches!(point.route, Route::First | Route::Rework) {
                self.active = self.active.saturating_sub(1);
            }
            point.route = Route::Dormant;
        }
        // Feed::accepted applies the receipt *after* the mark, except when a
        // newer WS edit already won. Decide on repair after both callbacks.
        if point.mark == Mark::Accepted && !point.matching && self.defending(index) {
            self.receipts.push(index);
        }
    }
}

pub(super) fn restore(job: &mut Job) -> Result<()> {
    if job.saved.images.is_empty() {
        return Ok(());
    }
    job.campaign.owners = Owners::new(&job.saved)?;
    job.campaign.images = job
        .saved
        .images
        .iter()
        .map(|layer| Image::new(layer, &job.points))
        .collect();
    advance(job);
    for owner in 0..job.campaign.images.len() {
        if let Some(image) = job.campaign.images.get(owner)
            && image.status().state == ImageState::Queued
            && image.defending()
        {
            visit(job, owner, resume_defense);
        }
    }
    Ok(())
}

fn resume_defense(job: &mut Job, owner: usize, index: usize) {
    if job
        .points
        .get(index)
        .is_some_and(|point| point.terminal() || point.route == Route::Restored)
    {
        start(job, owner, index);
    }
}

pub(super) fn restart(job: &mut Job) {
    for (image, layer) in job.campaign.images.iter_mut().zip(&job.saved.images) {
        if image.status().state == ImageState::Incomplete {
            image.retry(layer, &job.points);
        }
    }
    job.campaign.checked = None;
    advance(job);
}

fn advance(job: &mut Job) {
    let mut foreground = None;
    for owner in 0..job.campaign.images.len() {
        let Some(image) = job.campaign.images.get_mut(owner) else {
            continue;
        };
        if image.activate(foreground) {
            visit(job, owner, start);
        }
        if let Some(current) = job.campaign.images.get_mut(owner) {
            current.settle();
            if current.status().state == ImageState::Drawing {
                foreground = Some(owner);
            }
        }
        stage(job, owner);
    }
}

// Coalesce transitions until the next journal handoff, including checks that
// completed without changing a single mark. Keep saved() in step with SQLite.
fn stage(job: &mut Job, owner: usize) {
    if let Some(image) = job.campaign.images.get(owner)
        && let Some(layer) = job.saved.images.get_mut(owner)
        && layer.repair != image.progress()
    {
        layer.repair = image.progress();
        let _ = job.campaign.progress.insert(owner, layer.repair);
    }
}

// The manifest remains immutable. Copy one index at a time instead of cloning
// the traversal (which can include every pixel on the board).
fn visit(job: &mut Job, owner: usize, apply: Visit) {
    let Some(count) = job.saved.images.get(owner).map(|layer| layer.indices.len()) else {
        return;
    };
    for offset in 0..count {
        if let Some(&index) = job
            .saved
            .images
            .get(owner)
            .and_then(|layer| layer.indices.get(offset))
        {
            apply(job, owner, index);
        }
    }
}

fn start(job: &mut Job, owner: usize, index: usize) {
    let Some(point) = job.points.get_mut(index) else {
        return;
    };
    if point.mark != Mark::Open {
        if point.mark == Mark::Unresolved && job.campaign.defending(index) {
            let _ = job.campaign.review.insert(index);
        }
        protect(job, index);
        return;
    }
    let Some(image) = job.campaign.images.get_mut(owner) else {
        return;
    };
    if !image.start(index, point) {
        return;
    }
    job.campaign.active = job.campaign.active.saturating_add(1);
    if !job.skip_matching(index) {
        job.enqueue(index);
    }
}

fn reopen(job: &mut Job, index: usize) {
    let Some(point) = job.points.get_mut(index) else {
        return;
    };
    if !matches!(
        point.mark,
        Mark::Matched | Mark::Accepted | Mark::Unresolved
    ) {
        return;
    }
    point.reset_budget(Route::Rework);
    job.campaign.active = job.campaign.active.saturating_add(1);
    job.transition(index, Mark::Open);
    job.campaign.push(index);
}

pub(super) fn protect(job: &mut Job, index: usize) {
    if let Some(point) = job.points.get(index)
        && !point.matching
        && !point.cooling
        && matches!(point.mark, Mark::Accepted | Mark::Matched)
        && job.campaign.defending(index)
    {
        reopen(job, index);
    }
}

pub(super) fn cool(job: &mut Job, index: usize) {
    if let Some(point) = job.points.get_mut(index)
        && point.route == Route::Rework
        && !point.cooling
        && job.campaign.defending(index)
    {
        point.cooling = true;
        let start = job.campaign.clock.unwrap_or_else(Instant::now);
        job.campaign.cooling.push_back((start, index));
    }
}

fn reconsider(job: &mut Job, now: Instant) {
    job.campaign.clock = Some(now);
    while let Some(index) = job.campaign.receipts.pop() {
        protect(job, index);
    }
    while let Some(&(start, index)) = job.campaign.cooling.front() {
        if now.saturating_duration_since(start) < DEFENSE_INTERVAL {
            break;
        }
        let _ = job.campaign.cooling.pop_front();
        if let Some(point) = job.points.get_mut(index) {
            point.cooling = false;
            if point.confirmed {
                resolve_miss(job, index);
                continue;
            }
        }
        protect(job, index);
    }
}

pub(super) fn checked(job: &mut Job, now: Instant) {
    let Some(check) = job.campaign.checking.take() else {
        return;
    };
    job.campaign.checked = Some(now);
    for owner in check.images {
        if let Some(image) = job.campaign.images.get_mut(owner) {
            image.check_round();
            visit(job, owner, reconcile);
        }
    }
    // Feed already merged all RGB changes; only failed coordinates need review.
    for index in check.misses {
        resolve_miss(job, index);
    }
}

pub(super) fn confirm_miss(job: &mut Job, index: usize) {
    if !job.campaign.review.remove(&index) {
        return;
    }
    if let Some(point) = job.points.get_mut(index)
        && point.cooling
    {
        point.confirmed = true;
        return;
    }
    resolve_miss(job, index);
}

fn resolve_miss(job: &mut Job, index: usize) {
    let Some(point) = job.points.get(index) else {
        return;
    };
    if point.mark != Mark::Unresolved {
        return;
    }
    if point.matching {
        job.transition(index, Mark::Matched);
    } else {
        reopen(job, index);
    }
}

fn reconcile(job: &mut Job, owner: usize, index: usize) {
    let Some(point) = job.points.get(index) else {
        return;
    };
    if point.matching {
        if point.mark == Mark::Unresolved {
            job.transition(index, Mark::Matched);
        }
        return;
    }
    correct(job, owner, index, point.mark);
}

fn correct(job: &mut Job, owner: usize, index: usize, mark: Mark) {
    let Some(image) = job.campaign.images.get_mut(owner) else {
        return;
    };
    if image.status().state == ImageState::Incomplete {
        if matches!(mark, Mark::Accepted | Mark::Matched) {
            job.transition(index, Mark::Unresolved);
        }
    } else {
        image.track(index);
        reopen(job, index);
    }
}

pub(super) fn maintain(job: &mut Job, now: Instant) -> Maintenance {
    if job.campaign.images.is_empty() {
        return if job.complete() {
            Maintenance::Done
        } else {
            Maintenance::Working
        };
    }
    reconsider(job, now);
    advance(job);
    action(&mut job.campaign, now)
}

fn action(campaign: &mut Campaign, now: Instant) -> Maintenance {
    if campaign.begin_check(now) {
        return Maintenance::Check;
    }
    if campaign.active > 0 {
        Maintenance::Working
    } else if campaign.watching() {
        Maintenance::Watch
    } else {
        Maintenance::Done
    }
}
