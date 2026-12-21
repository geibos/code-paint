use anyhow::Result;
use hdrhistogram::Histogram;
use model::Snapshot;
use num_traits::ToPrimitive as _;
use std::{
    mem,
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

/// Latency is stored in microseconds, rate samples in one-second buckets.
pub struct Metrics {
    api: Histogram<u64>,
    lan: Histogram<u64>,
    requests: u32,
    accepted: u32,
    last: Instant,
    boundary: Instant,
}

fn quantiles(hist: &Histogram<u64>) -> [f64; 3] {
    [0.50, 0.95, 0.99].map(|fraction| {
        Duration::from_micros(hist.value_at_quantile(fraction)).as_secs_f64() * 1000.0
    })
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
            api: Histogram::new_with_max(120_000_000, 2)?,
            lan: Histogram::new_with_max(120_000_000, 2)?,
            requests: 0,
            accepted: 0,
            last: started,
            boundary: started,
        })
    }
    /// Record one completed API request, including errors.
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "The public API records the binary server receipt, not a mode switch"
    )]
    pub fn api(&mut self, duration: Duration, accepted: bool) {
        self.api.saturating_record(micros(duration));
        self.requests = self.requests.saturating_add(1);
        self.accepted = self.accepted.saturating_add(u32::from(accepted));
    }
    /// Record an observation from the local network.
    pub fn lan(&mut self, latency_ms: f64) {
        if let Ok(duration) = Duration::try_from_secs_f64(latency_ms / 1000.0) {
            self.lan.saturating_record(micros(duration));
        }
    }
    /// Advance at most once per second; show no ETA without observed receipts.
    pub fn refresh(&mut self, view: &mut Snapshot) {
        self.refresh_at(view, Instant::now());
    }

    fn refresh_at(&mut self, view: &mut Snapshot, now: Instant) {
        let seconds = now.saturating_duration_since(self.boundary).as_secs();
        if seconds == 0 {
            return;
        }
        let elapsed = now.saturating_duration_since(self.last);
        self.boundary = self
            .boundary
            .checked_add(Duration::from_secs(seconds))
            .unwrap_or(now);
        self.last = now;
        view.requests_ps = f64::from(mem::take(&mut self.requests)) / elapsed.as_secs_f64();
        view.accepted_ps = f64::from(mem::take(&mut self.accepted)) / elapsed.as_secs_f64();
        view.rtt_ms = quantiles(&self.api);
        view.lan_ms = quantiles(&self.lan);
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
