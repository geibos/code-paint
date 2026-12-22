use anyhow::Result;
use hdrhistogram::Histogram;
use http::Samples;
pub use http::{HttpOutcome, Operation, RequestTiming};
pub use journal::JournalMeter;
use model::{Challenge, Snapshot};
use num_traits::ToPrimitive as _;
use performance::Window;
pub use performance::bandwidth;
use std::{
    mem,
    time::{Duration, Instant},
};

mod http;
mod journal;
mod performance;
#[cfg(test)]
mod tests;

/// Latency is stored in microseconds, rate samples in one-second buckets.
pub struct Metrics {
    api: Histogram<u64>,
    lan: Histogram<u64>,
    lan_queue: Histogram<u64>,
    lan_handle: Histogram<u64>,
    pricing: Samples,
    publish: Samples,
    config: Samples,
    board: Samples,
    performance: Window,
    requests: u32,
    accepted: u32,
    last: Instant,
    boundary: Instant,
}

fn histogram() -> Result<Histogram<u64>> {
    Ok(Histogram::new_with_max(120_000_000, 2)?)
}

fn quantile(hist: &Histogram<u64>, fraction: f64) -> f64 {
    Duration::from_micros(hist.value_at_quantile(fraction)).as_secs_f64() * 1000.0
}

fn quantiles(hist: &Histogram<u64>) -> [f64; 3] {
    [0.50, 0.95, 0.99].map(|fraction| quantile(hist, fraction))
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn sample(series: &mut Vec<u64>, count: f64) {
    if series.len() >= 60 {
        let _ = series.remove(0);
    }
    series.push(count.max(0.0).round().to_u64().unwrap_or(u64::MAX));
}

impl Metrics {
    /// Start an independent observation window.
    ///
    /// # Errors
    /// Propagates invalid histogram bounds.
    pub fn new() -> Result<Self> {
        let started = Instant::now();
        Ok(Self {
            api: histogram()?,
            lan: histogram()?,
            lan_queue: histogram()?,
            lan_handle: histogram()?,
            pricing: Samples::new()?,
            publish: Samples::new()?,
            config: Samples::new()?,
            board: Samples::new()?,
            performance: Window::default(),
            requests: 0,
            accepted: 0,
            last: started,
            boundary: started,
        })
    }

    /// Record one completed call, including errors. Only a successful POST is an acceptance.
    pub fn api(&mut self, operation: Operation, timing: RequestTiming, outcome: HttpOutcome) {
        let samples = match operation {
            Operation::Pricing => &mut self.pricing,
            Operation::Publish => &mut self.publish,
            Operation::Config => &mut self.config,
            Operation::Board => &mut self.board,
        };
        samples.record(timing, outcome);
        self.api.saturating_record(micros(timing.service));
        self.requests = self.requests.saturating_add(1);
        if operation == Operation::Publish && outcome == HttpOutcome::Success {
            self.accepted = self.accepted.saturating_add(1);
        }
    }

    /// Start sampling after the initial board merge, before any new work is admitted.
    pub fn begin_coverage(&mut self, generation: u64, on_board: usize) {
        self.performance
            .begin(generation, on_board, self.publish.successes());
    }

    /// Record one decoded price, including its actual memory cost and surcharge.
    pub fn quote(&mut self, price: Challenge) {
        self.performance.quote(price);
    }

    /// Record an observation from the local network.
    pub fn lan(&mut self, latency_ms: f64) {
        if let Ok(duration) = Duration::try_from_secs_f64(latency_ms / 1000.0) {
            self.lan.saturating_record(micros(duration));
        }
    }

    /// Measure local dispatch independently of heartbeat round trips.
    pub fn lan_event(&mut self, queue: Duration, handling: Duration) {
        self.lan_queue.saturating_record(micros(queue));
        self.lan_handle.saturating_record(micros(handling));
    }

    fn refresh_lan(&self, view: &mut Snapshot) {
        view.lan_ms = quantiles(&self.lan);
        let stats = &mut view.diagnostics;
        stats.lan_events = self.lan_queue.len();
        stats.lan_queue_ms = quantiles(&self.lan_queue);
        stats.lan_handle_ms = quantiles(&self.lan_handle);
    }

    /// Publish new outcomes now; advance rates and histories at one-second boundaries.
    pub fn refresh(&mut self, view: &mut Snapshot) {
        self.refresh_at(view, Instant::now());
    }

    fn refresh_at(&mut self, view: &mut Snapshot, now: Instant) {
        let seconds = now.saturating_duration_since(self.boundary).as_secs();
        let elapsed = (seconds > 0).then(|| now.saturating_duration_since(self.last).as_secs_f64());
        self.pricing.refresh(&mut view.http.pricing, elapsed);
        self.publish.refresh(&mut view.http.publish, elapsed);
        self.config.refresh(&mut view.http.config, elapsed);
        self.board.refresh(&mut view.http.board, elapsed);
        self.performance.refresh(view, now);
        self.refresh_lan(view);
        if let Some(interval) = elapsed {
            self.boundary = self
                .boundary
                .checked_add(Duration::from_secs(seconds))
                .unwrap_or(now);
            self.last = now;
            self.advance(view, seconds, interval);
        }
    }

    fn advance(&mut self, view: &mut Snapshot, seconds: u64, elapsed: f64) {
        view.requests_ps = f64::from(mem::take(&mut self.requests)) / elapsed;
        view.accepted_ps = f64::from(mem::take(&mut self.accepted)) / elapsed;
        view.rtt_ms = quantiles(&self.api);
        for _ in 1..seconds.min(60) {
            sample(&mut view.compute_history, 0.0);
            sample(&mut view.accepted_history, 0.0);
        }
        record_history(view);
        view.eta = estimate_remaining(view);
    }
}

fn record_history(view: &mut Snapshot) {
    let compute = view
        .nodes
        .iter()
        .filter(|node| node.connected)
        .map(|node| node.cpu_hps + node.gpu_hps)
        .sum();
    sample(&mut view.compute_history, compute);
    sample(&mut view.accepted_history, view.accepted_ps);
}

fn estimate_remaining(view: &Snapshot) -> Option<f64> {
    let remaining = view
        .total
        .saturating_sub(view.passed)
        .saturating_sub(view.unresolved);
    if view.accepted_ps > 0.0 && remaining > 0 {
        remaining.to_f64().map(|pixels| pixels / view.accepted_ps)
    } else {
        None
    }
}
