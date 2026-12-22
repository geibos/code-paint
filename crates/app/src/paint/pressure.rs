//! Both windows require unmet demand and HTTP service time, not just delayed
//! processing of completed requests. A POST only counts when Canvas accepts it.
use super::{PROGRESS_WATERMARK, Pipeline, Runtime, VERIFIED_LIMIT};
use decision::{Decision, Reason};
use engine::{HttpOutcome, Job};
use num_traits::ToPrimitive as _;
use std::{
    mem,
    time::{Duration, Instant},
};

mod decision;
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
    refusal: Option<Reason>,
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
        self.restore(LIVE_START);
    }

    pub(super) fn restore(&mut self, limit: usize) {
        self.limit = limit.clamp(self.floor, self.ceiling);
    }

    pub(super) const fn limit(&self) -> usize {
        self.limit
    }

    pub(super) const fn pressure(&self) -> f64 {
        self.pressure
    }

    pub(super) fn completed(&mut self, end: Instant, duration: Duration, outcome: HttpOutcome) {
        match outcome {
            HttpOutcome::Success => {}
            // Recovery handles transport faults once it knows whether this
            // was an orderly shutdown. Neither case is an HTTP refusal.
            HttpOutcome::Failed | HttpOutcome::Status(409) => return,
            HttpOutcome::Status(code) => {
                self.interval.refusal = Some(Reason::Status(code));
                return;
            }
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

    pub(super) const fn downstream_refused(&mut self, code: u16) {
        self.interval.refusal = Some(Reason::Downstream(code));
    }

    pub(super) fn rotate(&mut self, now: Instant) {
        // A partial sample spanning a reconnect is not a capacity probe.
        // Preserve a real refusal that arrived in the same batch.
        self.interval.refusal = self.restart(now).refusal;
        self.quiet = 0;
    }

    pub(super) fn transport_fault(&mut self, now: Instant, cause: &'static str) -> Decision {
        let _ = self.restart(now);
        self.back_off(now, Reason::Transport(cause))
    }

    pub(super) fn suspend(&mut self) -> Decision {
        let now = Instant::now();
        let refusal = self.restart(now).refusal;
        // Discard partial demand, not the reference for an unfinished probe.
        self.pressure = 0.0;
        self.demand = Demand::Satisfied;
        self.quiet = 0;
        refusal.map_or(Decision::Hold, |cause| self.back_off(now, cause))
    }

    fn restart(&mut self, now: Instant) -> Interval {
        self.since = now;
        self.check_after = INTERVAL;
        self.last = now;
        mem::take(&mut self.interval)
    }

    fn back_off(&mut self, now: Instant, cause: Reason) -> Decision {
        // A batch of in-flight requests can fail together, even across a sync.
        if self
            .last_fault_cut
            .is_none_or(|last| now.saturating_duration_since(last) >= INTERVAL)
        {
            self.last_fault_cut = Some(now);
            self.shrink(cause)
        } else {
            Decision::Hold
        }
    }

    fn observe(&mut self, now: Instant, demand: Demand) -> Decision {
        if self.demand == Demand::Starved {
            let delta = now.saturating_duration_since(self.last);
            self.interval.starved = self.interval.starved.saturating_add(delta);
        }
        self.last = now;
        self.demand = demand;
        let elapsed = now.saturating_duration_since(self.since);
        if elapsed >= self.check_after {
            self.adjust(now, elapsed)
        } else {
            Decision::Hold
        }
    }

    fn adjust(&mut self, now: Instant, elapsed: Duration) -> Decision {
        let seconds = elapsed.as_secs_f64();
        self.pressure = self.interval.starved.as_secs_f64() / seconds;
        let slots = self.limit.to_f64().unwrap_or_default();
        let count = f64::from(self.interval.count);
        let occupied = self.interval.occupied.as_secs_f64();
        // Keep the same origin across slow replies. Short reset intervals
        // otherwise discard both partial windows and most of their service.
        let sparse = count < slots || seconds * count < 3.0 * occupied;
        if let Some(cause) = self.interval.refusal {
            let _ = self.restart(now);
            return self.back_off(now, cause);
        }
        if self.starved() && sparse {
            return self.wait_for_sample(now, elapsed);
        }
        let sample = self.restart(now).sample(self.limit, count / seconds);
        self.evaluate(sample, occupied / seconds, slots)
    }

    fn wait_for_sample(&mut self, now: Instant, elapsed: Duration) -> Decision {
        if elapsed < Duration::from_secs(20) {
            self.check_after = elapsed.saturating_add(INTERVAL);
            return Decision::Hold;
        }
        let _ = self.restart(now);
        self.shrink(Reason::Sparse)
    }

    const fn starved(&self) -> bool {
        self.pressure >= 0.25
    }

    fn evaluate(&mut self, sample: Baseline, busy: f64, slots: f64) -> Decision {
        self.cooldown = self.cooldown.saturating_sub(1);
        if self.starved() {
            return self.probe(sample, busy, slots);
        }
        if busy < slots * 0.25 {
            self.quiet = self.quiet.saturating_add(1);
            if self.quiet >= 5 && self.limit > self.floor {
                return self.shrink(Reason::Idle);
            }
        } else {
            self.quiet = 0;
        }
        Decision::Hold
    }

    fn probe(&mut self, sample: Baseline, busy: f64, slots: f64) -> Decision {
        self.quiet = 0;
        if let Some(old) = self.baseline {
            if sample.rate < old.rate * 1.1 {
                return self.shrink(Reason::NoGain(old.rate, sample.rate));
            }
            // At +50% mean latency, hold the probe against its original
            // baseline. A transient burst must not validate the next doubling.
            if sample.latency.saturating_mul(2) >= old.latency.saturating_mul(3) {
                return Decision::Hold;
            }
            self.baseline = None;
        }
        if busy >= slots * 0.65 && self.limit < self.ceiling && self.cooldown == 0 {
            self.baseline = Some(sample);
            return self.resize(
                self.limit.saturating_mul(2).min(self.ceiling),
                Reason::Saturated,
            );
        }
        Decision::Hold
    }

    fn shrink(&mut self, cause: Reason) -> Decision {
        let target = self
            .baseline
            .take()
            .map_or_else(|| self.limit.div_ceil(2).max(self.floor), |old| old.limit);
        self.quiet = 0;
        self.cooldown = COOLDOWN;
        self.resize(target, cause)
    }

    const fn resize(&mut self, target: usize, cause: Reason) -> Decision {
        if self.limit == target {
            return Decision::Hold;
        }
        let previous = mem::replace(&mut self.limit, target);
        Decision::Changed(previous, target, cause)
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

pub(super) fn suspend(app: &mut Runtime) {
    if let Some(pipe) = &mut app.pipeline {
        let price = pipe.window.suspend();
        let post = pipe.posts.suspend();
        price.record(app, "GET price");
        post.record(app, "POST");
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
        let price = active.window.observe(now, prices);
        let post = active.posts.observe(now, posts);
        price.record(app, "GET price");
        post.record(app, "POST");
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
