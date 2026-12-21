use serde::{Deserialize, Serialize};

/// Coordinator timings in milliseconds, percentiles ordered p50, p95, p99.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Diagnostics {
    /// LAN events handled in this pass, independent of heartbeat count.
    pub lan_events: u64,
    /// Local channel wait from emission to dequeue.
    pub lan_queue_ms: [f64; 3],
    /// Time spent in the event handler, including any immediate scheduling.
    pub lan_handle_ms: [f64; 3],
    /// Local progress commits, not the number of points waiting for the API.
    pub journal: JournalStats,
    /// Recent executor idle time by pipeline stage.
    pub waits: WaitStats,
}

/// Single-writer progress transactions; timings in ms (p50, p95, p99).
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct JournalStats {
    /// Completed transactions, including failed attempts.
    pub transactions: u64,
    /// Failed transactions.
    pub failures: u64,
    /// Number of progress marks in the most recent batch.
    pub last_rows: usize,
    /// Largest observed progress batch.
    pub max_rows: usize,
    /// Total progress marks submitted to the writer.
    pub rows: u64,
    /// Time from dispatch until the writer starts.
    pub queue_ms: [f64; 3],
    /// Execution time on the writer thread, including commit.
    pub service_ms: [f64; 3],
    /// Return from the writer until acknowledgement on the coordinator.
    pub delivery_ms: [f64; 3],
}

/// Wall time in the last minute; simultaneous waits count once.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct WaitStats {
    /// Duration of active observation, excluding pauses.
    pub observed_secs: f64,
    /// Time with at least one online executor waiting for work.
    pub waiting_secs: f64,
    /// Seconds by cause: pricing, scheduler, compute, verify, journal, publish, sync, tail.
    pub reasons: [f64; 8],
}
