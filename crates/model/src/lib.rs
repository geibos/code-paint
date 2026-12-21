//! Shared canvas, placement, computation and terminal message contracts.

mod canvas;
mod compute;
mod placement;
mod session;

#[cfg(test)]
mod tests;

pub use canvas::{Board, Pixel};
pub use compute::{Challenge, Node, Outcome, Profile, Work};
pub use placement::{Candidate, Order, Preview, Request};
pub use session::{Action, Phase, Snapshot};
