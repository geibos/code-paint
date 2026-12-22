use super::{histogram, micros, quantile, quantiles};
use anyhow::Result;
use core::{mem, time::Duration};
use hdrhistogram::Histogram;
use model::{RequestStats, StatusCounts};

/// Coordinator operations measured during a pass, including their dry-run equivalents.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// Per-pixel price GET.
    Pricing,
    /// Single-pixel POST.
    Publish,
    /// Canvas metadata GET.
    Config,
    /// RGB layer GET.
    Board,
}

/// Final result of a call that actually started. An unsent request has no outcome.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HttpOutcome {
    /// Successfully decoded result or confirmed publication.
    Success,
    /// Explicit refusal or other unexpected status.
    Status(u16),
    /// Transport, decoding or local failure without a usable HTTP status.
    Failed,
}

/// Non-overlapping measurements on the coordinator's monotonic clock.
#[derive(Clone, Copy)]
pub struct RequestTiming {
    /// Admission to the first poll of the request.
    pub start: Duration,
    /// First poll through completion, including decoding.
    pub service: Duration,
    /// Completion to dequeue by the coordinator.
    pub delivery: Duration,
}

pub(super) struct Samples {
    start: Histogram<u64>,
    service: Histogram<u64>,
    delivery: Histogram<u64>,
    status: StatusCounts,
    total: u64,
    completed: u32,
}

impl Samples {
    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            start: histogram()?,
            service: histogram()?,
            delivery: histogram()?,
            status: StatusCounts::default(),
            total: 0,
            completed: 0,
        })
    }

    pub(super) const fn successes(&self) -> u64 {
        self.status.success
    }

    pub(super) fn record(&mut self, timing: RequestTiming, outcome: HttpOutcome) {
        self.start.saturating_record(micros(timing.start));
        self.service.saturating_record(micros(timing.service));
        self.delivery.saturating_record(micros(timing.delivery));
        self.completed = self.completed.saturating_add(1);
        self.total = self.total.saturating_add(1);
        let count = match outcome {
            HttpOutcome::Success => &mut self.status.success,
            HttpOutcome::Status(400) => &mut self.status.invalid,
            HttpOutcome::Status(403) => &mut self.status.forbidden,
            HttpOutcome::Status(409) => &mut self.status.conflicts,
            HttpOutcome::Status(429) => &mut self.status.limited,
            HttpOutcome::Status(500..=599) => &mut self.status.server,
            HttpOutcome::Status(_) => &mut self.status.other,
            HttpOutcome::Failed => &mut self.status.failed,
        };
        *count = count.saturating_add(1);
    }

    pub(super) fn refresh(&mut self, stats: &mut RequestStats, interval: Option<f64>) {
        if let Some(seconds) = interval {
            stats.rate = f64::from(mem::take(&mut self.completed)) / seconds;
        }
        // A pass can stop between bucket boundaries. Publish its final calls immediately.
        if stats.total != self.total {
            stats.total = self.total;
            stats.status = self.status;
            stats.service_ms = quantiles(&self.service);
            stats.start_ms = quantile(&self.start, 0.95);
            stats.delivery_ms = quantile(&self.delivery, 0.95);
        }
    }
}
