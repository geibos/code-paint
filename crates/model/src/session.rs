use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use serde::{Deserialize, Serialize};

use crate::{ImageControl, ImageStatus, Node, PaintMode, Preview, Request};

/// Current stage of the local session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    /// Waiting for a job or assignment.
    #[default]
    Idle,
    /// Measuring local compute performance.
    Calibrating,
    /// Loading the image and sampling the canvas.
    Preparing,
    /// Waiting for the operator to approve a placement.
    Ready,
    /// Processing work.
    Running,
    /// Work is suspended but can resume.
    Paused,
    /// Work has stopped with a checkpoint.
    Stopped,
    /// The pass ended, possibly with unresolved targets.
    Finished,
    /// Another coordinator was detected.
    Conflict,
}

/// Chronological Pong round trips in ms, with explicit disconnect markers.
pub type RttHistory = VecDeque<Option<f64>>;

/// Read-only session state published to the terminal.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Role, simulation policy, consent, checkpoint and sync are independent observations"
)]
pub struct Snapshot {
    /// Whether this machine coordinates the cluster.
    pub coordinator: bool,
    /// Whether live jobs are forbidden for this session.
    pub dry_only: bool,
    /// Whether the current job uses the simulator.
    pub dry_run: bool,
    /// Current session stage.
    pub phase: Phase,
    /// Display name of the local node.
    pub name: String,
    /// Canvas nickname for painting.
    pub author: String,
    /// Confirmed name for the active collection, independent of the next job's name.
    #[serde(default)]
    pub locked_author: String,
    /// Canvas destination displayed before approval.
    pub endpoint: String,
    /// Current status message for the operator.
    pub status: String,
    /// Local and remote cluster participants.
    pub nodes: Vec<Node>,
    /// Last 60 heartbeat samples per peer ID, in milliseconds; gaps mark disconnects.
    #[serde(default)]
    pub rtt_history: BTreeMap<String, RttHistory>,
    /// Recent session log messages.
    pub logs: Vec<String>,
    /// Placement choices shared across updates until a new preview is prepared.
    pub preview: Option<Arc<Preview>>,
    /// Image jobs in the current generation or pending restore.
    #[serde(default)]
    pub images: Vec<ImageStatus>,
    /// Policies of the pictures being authorized.
    #[serde(default)]
    pub preview_modes: Vec<PaintMode>,
    /// A new picture is being proposed alongside an active collection.
    #[serde(default)]
    pub adding: bool,
    /// Identifies one proposal independently of ongoing changes to the canvas.
    #[serde(default)]
    pub preview_id: u64,
    /// Token for commands targeting a specific image list.
    #[serde(default)]
    pub generation: u64,
    /// Recent throughput interruptions with diagnostic evidence.
    #[serde(default)]
    pub drops: Vec<String>,
    /// The local OS has granted the idle sleep assertion.
    #[serde(default)]
    pub awake: bool,
    /// Whether an unfinished job can be recovered.
    pub resumable: bool,
    /// Mode and endpoint of the persisted job, independent of the current session.
    pub saved_destination: String,
    /// Whether `--yes` permits skipping the live confirmation prompt.
    pub yes: bool,
    /// Current job description.
    pub job: String,
    /// Number of targets in the job.
    pub total: usize,
    /// Targets passed, including both matches and confirmed writes.
    pub passed: usize,
    /// Targets skipped because the color already matched.
    pub matched: usize,
    /// Confirmed writes, including receipts retained in the checkpoint.
    pub accepted: usize,
    /// Successful writes this pass, unavailable from checkpoint marks alone.
    #[serde(default)]
    pub pass_paints: Option<crate::PaintLanes>,
    /// Targets awaiting pricing admission, excluding in-flight requests.
    #[serde(default)]
    pub unpriced: crate::PaintLanes,
    /// Targets matching the latest local copy of the canvas.
    pub on_board: usize,
    /// Targets left unresolved for manual retry.
    pub unresolved: usize,
    /// Work waiting in the queue.
    pub queued: usize,
    /// Coordinator pipeline occupancy, independent of unpriced image coordinates.
    pub queues: crate::Queues,
    /// Local operation metrics for the coordinator.
    pub http: crate::HttpStats,
    /// Observed HTTP versions and failure categories by operation.
    #[serde(default)]
    pub transport: crate::TransportStats,
    /// Throughput and price distribution for the rolling observation window.
    #[serde(default)]
    pub performance: crate::Performance,
    /// Timings and wait distribution observed locally by the coordinator.
    #[serde(default)]
    pub diagnostics: crate::Diagnostics,
    /// Elapsed job time in seconds.
    pub elapsed: f64,
    /// Observed confirmed writes per second.
    pub accepted_ps: f64,
    /// Estimated target throughput per second based on compute capacity.
    pub estimated_ps: f64,
    /// Estimated seconds remaining, if an observed rate is available.
    pub eta: Option<f64>,
    /// Canvas width in pixels.
    pub width: u32,
    /// Canvas height in pixels.
    pub height: u32,
    /// Base proof difficulty in leading zero bits.
    pub bits: u8,
    /// Proof memory cost in KiB per hash.
    pub kib: u32,
    /// Whether the local canvas copy is synchronized.
    pub synced: bool,
    /// Cause and stage of a coordinator refresh, blank when not refreshing.
    pub sync_detail: String,
    /// Board snapshots requested during this pass, including the initial read.
    pub refreshes: u64,
    /// Conflicting targets waiting to be checked on a fresh board.
    pub deferred: usize,
    /// Canvas round-trip times in milliseconds at p50, p95 and p99.
    pub rtt_ms: [f64; 3],
    /// LAN round-trip times in milliseconds at p50, p95 and p99.
    pub lan_ms: [f64; 3],
    /// Canvas requests per second.
    pub requests_ps: f64,
    /// Number of recorded errors.
    pub errors: u64,
    /// Number of recorded canvas conflicts.
    pub conflicts: u64,
    /// Number of reconnections.
    pub reconnects: u64,
    /// Compute throughput samples in chronological order.
    pub compute_history: Vec<u64>,
    /// Confirmed write samples in chronological order.
    pub accepted_history: Vec<u64>,
}

/// Operator commands sent from the terminal to the session.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Action {
    /// Prepare a preview without publishing pixels.
    Prepare(Request),
    /// Prepare a new picture with an explicit completion policy.
    Plan {
        /// Source, position, dimensions and traversal.
        request: Request,
        /// Action to take on completion or a conflicting edit.
        mode: PaintMode,
    },
    /// Add a confirmed picture to the active endpoint.
    Append {
        /// Selected position.
        candidate: usize,
        /// Immutable identity of the proposal being authorized.
        preview_id: u64,
    },
    /// Control a single picture without replacing the collection.
    Image {
        /// Zero-based position in the published list.
        index: usize,
        /// Requested state change.
        control: ImageControl,
        /// Identity of the targeted collection.
        generation: u64,
    },
    /// Start the selected placement or approve a recovered job.
    Start {
        /// Zero-based index in the current preview.
        candidate: usize,
        /// Whether the operator confirmed the start.
        confirmed: bool,
        /// Whether the operator agreed to replace an unfinished job.
        replace: bool,
    },
    /// Set the canvas nickname for the next job.
    SetName(String),
    /// Suspend work without discarding the job.
    Pause,
    /// Continue a paused job or request recovery of a stopped job.
    Resume,
    /// Stop processing and retain a checkpoint.
    Stop,
    /// Close the job and clear its checkpoint.
    Finish,
    /// Retry unresolved targets.
    Retry,
    /// Measure local compute performance again.
    Calibrate,
    /// Dismiss the pending placement preview.
    CancelPreview,
    /// Exit the application.
    Quit,
    /// Join the existing coordinator as a worker after a role conflict.
    Join,
}
