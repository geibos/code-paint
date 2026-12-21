use crate::Stage;
use serde::{Deserialize, Serialize};

/// Final responses observed for a single operation in the current pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusCounts {
    /// Successful replies.
    pub success: u64,
    /// Invalid request (400).
    pub invalid: u64,
    /// Closed or forbidden (403).
    pub forbidden: u64,
    /// Rejected price or duplicate (409).
    pub conflicts: u64,
    /// Rate limited (429).
    pub limited: u64,
    /// Server errors (5xx).
    pub server: u64,
    /// Other HTTP responses.
    pub other: u64,
    /// Network, decoding or local failure with no usable outcome.
    pub failed: u64,
}

/// Coordinator-side timing, measured without relying on synchronized clocks.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct RequestStats {
    /// Tasks holding admission slots, not the number of TCP sockets.
    pub slots: Stage,
    /// Completed calls per second over the last observation interval.
    pub rate: f64,
    /// Total completed calls in this pass.
    pub total: u64,
    /// Request start to decoded response, in milliseconds (p50, p95, p99).
    pub service_ms: [f64; 3],
    /// Admission to task start, in milliseconds (p95).
    pub start_ms: f64,
    /// Completion to handling on the coordinator, in milliseconds (p95).
    pub delivery_ms: f64,
    /// Outcome counters for this operation.
    pub status: StatusCounts,
}

/// Timing and outcomes for the running pass, excluding placement and calibration.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HttpStats {
    /// Per-point price requests.
    pub pricing: RequestStats,
    /// Submissions, excluding cancelled sends.
    pub publish: RequestStats,
    /// Event metadata reads.
    pub config: RequestStats,
    /// RGB snapshot reads.
    pub board: RequestStats,
    /// Quotes matching the base price known at receipt time.
    pub base_quotes: u64,
    /// Other successfully decoded quotes.
    pub other_quotes: u64,
    /// Last safe rejection summary without request bodies or coordinates.
    pub last_problem: String,
    /// Last price advertised with an HTTP 409, when supplied by the server.
    pub conflict_bits: Option<u8>,
    /// Fraction of the last control interval spent waiting on a saturated price window.
    pub pricing_pressure: f64,
    /// Fraction of the control interval with a backlog and at least 80% of POST slots reserved.
    #[serde(default)]
    pub publish_pressure: f64,
}
