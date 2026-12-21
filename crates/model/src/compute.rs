use serde::{Deserialize, Serialize};

use crate::Pixel;

/// Proof requirements issued for a pixel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    /// Epoch bytes supplied by the canvas.
    pub epoch: [u8; 16],
    /// Required leading zero bits, including the pixel surcharge.
    pub bits: u8,
    /// Memory cost per hash in KiB.
    pub kib: u32,
}

/// A bounded nonce search for one target pixel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    /// Assignment generation used to reject stale results.
    pub generation: u64,
    /// Assignment identifier echoed in the outcome.
    #[expect(clippy::min_ident_chars, reason = "Assignment wire key id")]
    pub id: u64,
    /// Coordinate and color covered by the proof.
    pub pixel: Pixel,
    /// Proof requirements for this search.
    pub challenge: Challenge,
    /// First nonce to try.
    pub start: u64,
    /// Maximum number of nonces to try.
    pub attempts: u32,
}

/// Result of a completed or interrupted nonce search.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    /// Generation of the original assignment.
    pub generation: u64,
    /// Identifier of the original assignment.
    #[expect(clippy::min_ident_chars, reason = "Assignment wire key id")]
    pub id: u64,
    /// A solution, or `None` if the search found no solution before stopping.
    pub nonce: Option<u64>,
    /// Number of hashes actually computed.
    pub hashes: u32,
}

/// Calibrated execution settings and throughput for one machine.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Profile {
    /// Number of CPU worker threads selected.
    pub threads: usize,
    /// Whether the GPU participates in computation.
    pub gpu: bool,
    /// Calibrated CPU hashes per second.
    pub cpu_hps: f64,
    /// Calibrated GPU hashes per second.
    pub gpu_hps: f64,
    /// Human-readable device description.
    pub device: String,
    /// Cache key identifying the hardware and compute implementation.
    pub fingerprint: String,
    /// Calibration or backend warning for the operator.
    pub warning: Option<String>,
}

/// A cluster participant and its latest reported statistics.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Node {
    /// Node identifier, independent of the display name.
    #[expect(clippy::min_ident_chars, reason = "Node wire key id")]
    pub id: String,
    /// Display name for the machine.
    pub name: String,
    /// Selected computation settings.
    pub profile: Profile,
    /// Current CPU hashes per second.
    pub cpu_hps: f64,
    /// Current GPU hashes per second.
    pub gpu_hps: f64,
    /// Network round-trip time in milliseconds.
    pub rtt_ms: f64,
    /// Whether the node is online.
    pub connected: bool,
    /// Whether the node is executing an assignment.
    pub busy: bool,
    /// Advertised capacity for work in a batch.
    pub capacity: u32,
}
