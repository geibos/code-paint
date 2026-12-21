use super::{RequestTiming, histogram, micros, quantiles};
use anyhow::Result;
use hdrhistogram::Histogram;
use model::JournalStats;

/// Progress batch sizes and non-overlapping writer timings for one pass.
pub struct JournalMeter {
    totals: JournalStats,
    queue: Histogram<u64>,
    service: Histogram<u64>,
    delivery: Histogram<u64>,
}

impl JournalMeter {
    /// Start an empty observation window.
    ///
    /// # Errors
    /// Propagates invalid histogram bounds.
    pub fn new() -> Result<Self> {
        Ok(Self {
            totals: JournalStats::default(),
            queue: histogram()?,
            service: histogram()?,
            delivery: histogram()?,
        })
    }

    /// Count all submitted marks, even when the transaction rolled back.
    pub fn record<T>(&mut self, rows: usize, timing: RequestTiming, outcome: &Result<T>) {
        self.queue.saturating_record(micros(timing.start));
        self.service.saturating_record(micros(timing.service));
        self.delivery.saturating_record(micros(timing.delivery));
        let stats = &mut self.totals;
        stats.transactions = stats.transactions.saturating_add(1);
        stats.failures = stats.failures.saturating_add(u64::from(outcome.is_err()));
        stats.last_rows = rows;
        stats.max_rows = stats.max_rows.max(rows);
        stats.rows = stats
            .rows
            .saturating_add(u64::try_from(rows).unwrap_or(u64::MAX));
    }

    /// Return percentiles over all acknowledged batches in the current pass.
    #[must_use]
    pub fn stats(&self) -> JournalStats {
        JournalStats {
            queue_ms: quantiles(&self.queue),
            service_ms: quantiles(&self.service),
            delivery_ms: quantiles(&self.delivery),
            ..self.totals
        }
    }

    /// Reuse the histogram allocations for the next pass.
    pub fn reset(&mut self) {
        self.totals = JournalStats::default();
        self.queue.reset();
        self.service.reset();
        self.delivery.reset();
    }
}
