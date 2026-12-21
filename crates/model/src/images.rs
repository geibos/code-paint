use serde::{Deserialize, Serialize};

/// What to do after drawing a picture's initial pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaintMode {
    /// Visit each target once, retaining manual retry for unresolved points.
    Once,
    /// Recheck the final result and retry missing colors while making progress.
    Repair,
    /// Maintain the frozen target, including after complete coverage.
    #[default]
    Defend,
}

/// Commands affecting a single member of the active collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImageControl {
    /// Suspend this image, retaining its position in the collection.
    Pause,
    /// Reactivate this image after reconciling with the board.
    Resume,
    /// Remove this image without erasing the canvas.
    Stop,
    /// Start a new explicitly confirmed pass over a finite image's misses.
    Retry,
}

/// Current activity of a single image.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImageState {
    /// Awaiting the foreground drawing slot.
    #[default]
    Queued,
    /// Making the initial pass.
    Drawing,
    /// Waiting for an authoritative board snapshot.
    Checking,
    /// Correcting changed colors or filling holes.
    Repairing,
    /// Watching for changes.
    Defending,
    /// Suspended by the operator.
    Paused,
    /// No more automatic work scheduled.
    Finished,
    /// Still missing colors after a bounded pass.
    Incomplete,
}

/// Current coverage of an individual image, counting shared targets in each.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ImageStatus {
    /// Name and placement of the source image.
    pub name: String,
    /// Policy chosen when confirming this image.
    pub mode: PaintMode,
    /// Scheduler state.
    pub state: ImageState,
    /// Target pixels, excluding fully transparent areas.
    pub total: usize,
    /// Targets whose latest known color matches the plan.
    pub matching: usize,
    /// Points that exhausted a pass or require reconciliation.
    pub unresolved: usize,
}
