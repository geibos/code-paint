//! Expand admission only when the ready queue is empty and request time accounts
//! for the occupied slots. A slow event loop by itself is not network pressure.
use super::{
    OUTBOX_LIMIT, PRICE_WINDOW, PROGRESS_WATERMARK, Pipeline, Runtime, VERIFIED_LIMIT, WRITE_WINDOW,
};
use anyhow::Result;
use engine::Job;
use model::Challenge;
use num_traits::ToPrimitive as _;
use std::{
    mem,
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

const CEILING: usize = 128;
const INTERVAL: Duration = Duration::from_secs(1);
const COOLDOWN: u8 = 15;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Demand {
    #[default]
    Satisfied,
    Starved,
}

#[derive(Default)]
struct Interval {
    starved: Duration,
    service: Duration,
    count: u32,
    failed: bool,
}

pub(super) struct PriceWindow {
    limit: usize,
    since: Instant,
    last: Instant,
    demand: Demand,
    interval: Interval,
    pressure: f64,
    baseline: Option<f64>,
    cooldown: u8,
    quiet: u8,
}

impl Default for PriceWindow {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            limit: PRICE_WINDOW,
            since: now,
            last: now,
            demand: Demand::Satisfied,
            interval: Interval::default(),
            pressure: 0.0,
            baseline: None,
            cooldown: 0,
            quiet: 0,
        }
    }
}

impl PriceWindow {
    pub(super) const fn limit(&self) -> usize {
        self.limit
    }

    pub(super) const fn pressure(&self) -> f64 {
        self.pressure
    }

    pub(super) fn completed(
        &mut self,
        end: Instant,
        duration: Duration,
        quote: &Result<Challenge>,
    ) {
        self.interval.failed |= quote.is_err();
        if end <= self.since {
            return;
        }
        let overlap = duration.min(end.saturating_duration_since(self.since));
        self.interval.service = self.interval.service.saturating_add(overlap);
        self.interval.count = self.interval.count.saturating_add(1);
    }

    pub(super) const fn rejected(&mut self) {
        self.interval.failed = true;
    }

    pub(super) fn suspend(&mut self) {
        self.since = Instant::now();
        self.last = self.since;
        self.interval = Interval::default();
        self.baseline = None;
        self.pressure = 0.0;
        self.demand = Demand::Satisfied;
        self.quiet = 0;
    }

    fn observe(&mut self, now: Instant, demand: Demand) {
        if self.demand == Demand::Starved {
            let delta = now.saturating_duration_since(self.last);
            self.interval.starved = self.interval.starved.saturating_add(delta);
        }
        self.last = now;
        self.demand = demand;
        let elapsed = now.saturating_duration_since(self.since);
        if elapsed >= INTERVAL {
            self.since = now;
            let sample = mem::take(&mut self.interval);
            self.adjust(&sample, elapsed.as_secs_f64());
        }
    }

    fn adjust(&mut self, sample: &Interval, elapsed: f64) {
        self.pressure = (sample.starved.as_secs_f64() / elapsed).min(1.0);
        let rate = f64::from(sample.count) / elapsed;
        let slots = self.limit.to_f64().unwrap_or_default();
        let busy = sample.service.as_secs_f64() / elapsed;
        if sample.failed {
            self.shrink();
            return;
        }
        // Wait for a full window of completions before judging a new limit.
        if self.starved() && f64::from(sample.count) < slots {
            return;
        }
        self.evaluate(rate, busy, slots);
    }

    const fn starved(&self) -> bool {
        self.pressure >= 0.25
    }

    fn evaluate(&mut self, rate: f64, busy: f64, slots: f64) {
        let hungry = self.starved();
        let previous = self.baseline.take();
        self.cooldown = self.cooldown.saturating_sub(1);
        if hungry && previous.is_some_and(|old| rate < old * 1.1) {
            self.shrink();
        } else if hungry && busy >= slots * 0.65 && rate >= slots / 2.0 {
            self.grow(rate);
        } else if !hungry && busy < slots * 0.25 {
            self.idle();
        } else {
            self.quiet = 0;
        }
    }

    fn idle(&mut self) {
        self.quiet = self.quiet.saturating_add(1);
        if self.quiet >= 5 && self.limit > PRICE_WINDOW {
            self.shrink();
        }
    }

    fn grow(&mut self, rate: f64) {
        self.quiet = 0;
        if self.limit < CEILING && self.cooldown == 0 {
            self.baseline = Some(rate);
            self.limit = self.limit.saturating_mul(2).min(CEILING);
        }
    }

    fn shrink(&mut self) {
        self.limit = self.limit.div_ceil(2).max(PRICE_WINDOW);
        self.baseline = None;
        self.quiet = 0;
        self.cooldown = COOLDOWN;
    }
}

pub(super) fn observe(app: &mut Runtime) {
    if app.view.dry_run {
        return;
    }
    let (Some(job), Some(pipe)) = (&app.job, &app.pipeline) else {
        return;
    };
    let demand = if needs_quotes(pipe, job) && app.has_work_demand() {
        Demand::Starved
    } else {
        Demand::Satisfied
    };
    if let Some(active) = &mut app.pipeline {
        active.window.observe(Instant::now(), demand);
    }
}

fn needs_quotes(pipe: &Pipeline, job: &Job) -> bool {
    pipe.pricing >= pipe.window.limit()
        && job.available() == 0
        && job.unpriced() > 0
        && job.dirty() < PROGRESS_WATERMARK
        && job.leased() < pipe.computing_limit()
        && pipe.publish_used() < OUTBOX_LIMIT
        && pipe.committed_slots() < WRITE_WINDOW
        && pipe.verified.len() < VERIFIED_LIMIT
}
