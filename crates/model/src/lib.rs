//! Shared canvas, placement, computation and terminal message contracts.

mod canvas;
mod compute;
mod diagnostics;
mod flow;
mod http;
mod images;
mod observability;
mod placement;
mod session;

#[cfg(test)]
mod tests;

pub use canvas::{Board, Pixel};
pub use compute::{BatchKey, Challenge, Node, Outcome, Profile, WINDOW, Work};
pub use diagnostics::{Diagnostics, JournalStats, WaitStats};
pub use flow::{PaintLane, PaintLanes, Queues, Stage, WaitReason};
pub use http::{HttpStats, RequestStats, StatusCounts};
pub use images::{ImageControl, ImageState, ImageStatus, PaintMode};
pub use observability::{ChannelStats, HttpMode, Performance, TransportStats};
pub use placement::{Candidate, Order, Preview, Request};
pub use session::{Action, Phase, RttHistory, Snapshot};
