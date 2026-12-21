//! Both windows require unmet demand and HTTP service time, not just delayed
//! processing of completed requests. A POST only counts when Canvas accepts it.
use super::{PROGRESS_WATERMARK, Pipeline, Runtime, VERIFIED_LIMIT};
use engine::{HttpOutcome, Job};
use num_traits::ToPrimitive as _;
use std::{
    mem,
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

const INTERVAL: Duration = Duration::from_secs(1);
const COOLDOWN: u8 = 15;
const LIVE_START: usize = 256;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Demand {
    #[default]
    Satisfied,
    Starved,
}

#[derive(Default)]
struct Interval {
    starved: Duration,
    occupied: Duration,
    service: Duration,
    count: u32,
    failed: bool,
}

#[derive(Clone, Copy)]
struct Baseline {
    limit: usize,
    rate: f64,
    latency: Duration,
}

pub(super) struct HttpWindow {
    floor: usize,
    ceiling: usize,
    limit: usize,
    since: Instant,
    check_after: Duration,
    last: Instant,
    demand: Demand,
    interval: Interval,
    pressure: f64,
    baseline: Option<Baseline>,
    last_fault_cut: Option<Instant>,
    cooldown: u8,
    quiet: u8,
}

impl HttpWindow {
    pub(super) fn new(initial: usize, ceiling: usize) -> Self {
        let now = Instant::now();
        let floor = initial.min(ceiling);
        Self {
            floor,
            ceiling,
            limit: floor,
            since: now,
            check_after: INTERVAL,
            last: now,
            demand: Demand::Satisfied,
            interval: Interval::default(),
            pressure: 0.0,
            baseline: None,
            last_fault_cut: None,
            cooldown: 0,
            quiet: 0,
        }
    }

    pub(super) fn start_live(&mut self) {
        self.limit = LIVE_START.clamp(self.floor, self.ceiling);
    }

    pub(super) const fn limit(&self) -> usize {
        self.limit
    }

    pub(super) const fn pressure(&self) -> f64 {
        self.pressure
    }

    pub(super) fn completed(&mut self, end: Instant, duration: Duration, outcome: HttpOutcome) {
        if outcome != HttpOutcome::Success {
            self.rejected();
            return;
        }
        if end <= self.since {
            return;
        }
        // Only occupancy is clipped at the boundary. Clipping latency too
        // makes slow calls look fast when they finish just after a probe starts.
        let overlap = duration.min(end.saturating_duration_since(self.since));
        self.interval.occupied = self.interval.occupied.saturating_add(overlap);
        self.interval.service = self.interval.service.saturating_add(duration);
        self.interval.count = self.interval.count.saturating_add(1);
    }

    pub(super) const fn rejected(&mut self) {
        self.interval.failed = true;
    }

    pub(super) fn transport_fault(&mut self, now: Instant) {
        // Consume the rejection recorded by completed() before the next
        // adjustment or sync can charge it a second time.
        let _ = self.restart(now);
        self.back_off(now);
    }

    pub(super) fn suspend(&mut self) {
        let now = Instant::now();
        if self.restart(now).failed {
            self.back_off(now);
        }
        // Discard partial demand, not the reference for an unfinished probe.
        self.pressure = 0.0;
        self.demand = Demand::Satisfied;
        self.quiet = 0;
    }

    fn restart(&mut self, now: Instant) -> Interval {
        self.since = now;
        self.check_after = INTERVAL;
        self.last = now;
        mem::take(&mut self.interval)
    }

    fn back_off(&mut self, now: Instant) {
        // A batch of in-flight requests can fail together, even across a sync.
        if self
            .last_fault_cut
            .is_none_or(|last| now.saturating_duration_since(last) >= INTERVAL)
        {
            self.last_fault_cut = Some(now);
            self.shrink();
        }
    }

    fn observe(&mut self, now: Instant, demand: Demand) {
        if self.demand == Demand::Starved {
            let delta = now.saturating_duration_since(self.last);
            self.interval.starved = self.interval.starved.saturating_add(delta);
        }
        self.last = now;
        self.demand = demand;
        let elapsed = now.saturating_duration_since(self.since);
        if elapsed >= self.check_after {
            self.adjust(now, elapsed);
        }
    }

    fn adjust(&mut self, now: Instant, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        self.pressure = self.interval.starved.as_secs_f64() / seconds;
        let slots = self.limit.to_f64().unwrap_or_default();
        let count = f64::from(self.interval.count);
        let occupied = self.interval.occupied.as_secs_f64();
        // Keep the same origin across slow replies. Short reset intervals
        // otherwise discard both partial windows and most of their service.
        let sparse = count < slots || seconds * count < 3.0 * occupied;
        if self.starved() && sparse && !self.interval.failed && elapsed < Duration::from_secs(20) {
            self.check_after = elapsed.saturating_add(INTERVAL);
            return;
        }
        let interval = self.restart(now);
        if interval.failed {
            self.back_off(now);
        } else if self.starved() && sparse {
            self.shrink();
        } else {
            let sample = interval.sample(self.limit, count / seconds);
            self.evaluate(sample, occupied / seconds, slots);
        }
    }

    const fn starved(&self) -> bool {
        self.pressure >= 0.25
    }

    fn evaluate(&mut self, sample: Baseline, busy: f64, slots: f64) {
        self.cooldown = self.cooldown.saturating_sub(1);
        if self.starved() {
            self.probe(sample, busy, slots);
        } else if busy < slots * 0.25 {
            self.idle();
        } else {
            self.quiet = 0;
        }
    }

    fn idle(&mut self) {
        self.quiet = self.quiet.saturating_add(1);
        if self.quiet >= 5 && self.limit > self.floor {
            self.shrink();
        }
    }

    fn probe(&mut self, sample: Baseline, busy: f64, slots: f64) {
        self.quiet = 0;
        if let Some(old) = self.baseline {
            if sample.rate < old.rate * 1.1 {
                self.shrink();
                return;
            }
            // At +50% mean latency, hold the probe against its original
            // baseline. A transient burst must not validate the next doubling.
            if sample.latency.saturating_mul(2) >= old.latency.saturating_mul(3) {
                return;
            }
            self.baseline = None;
        }
        if busy >= slots * 0.65 && self.limit < self.ceiling && self.cooldown == 0 {
            self.baseline = Some(sample);
            self.limit = self.limit.saturating_mul(2).min(self.ceiling);
        }
    }

    fn shrink(&mut self) {
        self.limit = self
            .baseline
            .take()
            .map_or_else(|| self.limit.div_ceil(2).max(self.floor), |old| old.limit);
        self.quiet = 0;
        self.cooldown = COOLDOWN;
    }
}

impl Interval {
    fn sample(&self, limit: usize, rate: f64) -> Baseline {
        Baseline {
            limit,
            rate,
            latency: self.service.checked_div(self.count).unwrap_or_default(),
        }
    }
}

pub(super) fn observe(app: &mut Runtime) {
    if app.view.dry_run {
        return;
    }
    let (Some(job), Some(pipe)) = (&app.job, &app.pipeline) else {
        return;
    };
    let prices = Demand::from(needs_quotes(pipe, job) && app.has_work_demand());
    let posts = Demand::from(pipe.post_backlog());
    if let Some(active) = &mut app.pipeline {
        let now = Instant::now();
        active.window.observe(now, prices);
        active.posts.observe(now, posts);
    }
}

impl From<bool> for Demand {
    fn from(saturated: bool) -> Self {
        if saturated {
            Self::Starved
        } else {
            Self::Satisfied
        }
    }
}

fn needs_quotes(pipe: &Pipeline, job: &Job) -> bool {
    pipe.pricing >= pipe.window.limit()
        && job.available() == 0
        && job.unpriced() > 0
        && job.dirty() < PROGRESS_WATERMARK
        && job.leased() < pipe.computing_limit()
        && pipe.publish_used() < pipe.outbox_limit()
        && pipe.committed_slots() < pipe.posts.limit()
        && pipe.verified.len() < VERIFIED_LIMIT
}
