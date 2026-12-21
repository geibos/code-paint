use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::Board;

type Position = (u16, u16);

/// Traversal order for the frozen targets of a job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Order {
    /// Spread early pixels across the image, then fill the gaps.
    #[default]
    Progressive,
    /// Visit successive rows from top to bottom.
    Scanline,
    /// Work outwards from the center.
    Center,
    /// Visit pixels in shuffled order.
    Random,
}

/// Image preparation options. Specify at most one dimension to preserve aspect ratio.
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct Request {
    /// Source image on the coordinator's filesystem.
    pub path: PathBuf,
    /// Requested output width in pixels.
    pub width: Option<u32>,
    /// Requested output height in pixels.
    pub height: Option<u32>,
    /// Top-left column and row, or `None` to search for placements.
    pub position: Option<Position>,
    /// Order in which the targets should be processed.
    pub order: Order,
    /// Whether to use the simulator instead of the live canvas.
    pub dry_run: bool,
}

/// One proposed placement with estimates based on the sampled canvas.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Candidate {
    /// Leftmost canvas column at full resolution.
    #[expect(
        clippy::min_ident_chars,
        reason = "Public placement coordinate paired with Pixel.x"
    )]
    pub x: u16,
    /// Topmost canvas row at full resolution.
    #[expect(
        clippy::min_ident_chars,
        reason = "Public placement coordinate paired with Pixel.y"
    )]
    pub y: u16,
    /// Targets already matching the background.
    pub matched: usize,
    /// Targets with nonzero source alpha.
    pub total: usize,
    /// Estimated work for changed targets in units of one base-price pixel.
    pub cost: f64,
    /// Thumbnail of the current canvas under the placement.
    pub background: Board,
    /// Thumbnail of the image composited over that background.
    pub preview: Board,
}

/// Prepared image dimensions and placement choices for operator review.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Preview {
    /// Options used to prepare this preview.
    pub request: Request,
    /// Full output width in pixels.
    pub width: u32,
    /// Full output height in pixels.
    pub height: u32,
    /// Placements in selection order.
    pub candidates: Vec<Candidate>,
    /// Whether cost estimates include observed pixel surcharges.
    pub heat_known: bool,
}
