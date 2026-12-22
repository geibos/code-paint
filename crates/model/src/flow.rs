use serde::{Deserialize, Serialize};

/// Coordinator observation at the time of the last published frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaitReason {
    /// No current measurement or no active pass.
    #[default]
    Unknown,
    /// No usable challenge yet.
    Pricing,
    /// Work can be assigned, awaiting demand or delivery.
    Scheduler,
    /// All return slots are reserved for assigned work.
    Compute,
    /// No room to verify more computed results.
    Verify,
    /// Waiting for local durable storage.
    Journal,
    /// A backlog is waiting for Canvas receipts.
    Publish,
    /// The board snapshot is not synchronized.
    Sync,
    /// Remaining points have already been assigned or are draining.
    Tail,
}

/// Current occupancy and admission ceiling, both in pixels.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stage {
    /// Pixels in this stage.
    pub used: usize,
    /// Current admission ceiling; zero means no active queue.
    pub limit: usize,
}

/// Role of a target in the current pass, preserved until its response arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaintLane {
    /// First visit during the foreground pass.
    Initial,
    /// Automatic correction or defense.
    Rework,
}

/// Local counters split by the route taken by the coordinator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaintLanes {
    /// Foreground drawing, including explicit new passes.
    pub initial: usize,
    /// Automatic corrections for Repair and Defend.
    pub rework: usize,
}

impl PaintLanes {
    /// Count one additional target or receipt in its original lane.
    pub const fn record(&mut self, lane: PaintLane) {
        let count = match lane {
            PaintLane::Initial => &mut self.initial,
            PaintLane::Rework => &mut self.rework,
        };
        *count = count.saturating_add(1);
    }
}

/// Disjoint coordinator counts. A pixel occurs at most once in this snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Queues {
    /// Price requests in flight.
    pub pricing: Stage,
    /// Priced targets waiting for an executor. Limit is the adaptive target.
    pub ready: Stage,
    /// Points awaiting a batch reply.
    pub computing: Stage,
    /// Received proofs queued for, or undergoing, verification.
    pub verify: Stage,
    /// Verified points awaiting durable intent confirmation.
    pub journal: Stage,
    /// Points reserved for publication or awaiting receipts.
    pub publish: Stage,
    /// Most immediate constraint on further assignments.
    pub reason: WaitReason,
}
