//! Validation shared by resume, edits and persistence of image manifests.

use super::{Checkpoint, Layer};
use anyhow::{Context as _, Result, ensure};
use model::{Pixel, Request};
use std::ops::Range;

// Mirror the canvas and image preparation limits. Shared pixels count once
// against the canvas, but once per owner against the manifest budget.
pub(super) const MAX_PIXELS: usize = 16 * 1024 * 1024;
pub(super) const MAX_OUTPUT: usize = 4 * 1024 * 1024;
pub(super) const MAX_IMAGES: usize = 4096;
pub(super) const MAX_MEMBERSHIPS: usize = 32 * 1024 * 1024;
type Size = (u32, u32);

pub(super) fn capacity(saved: &Checkpoint, extra: usize) -> Result<()> {
    let count = saved
        .images
        .len()
        .max(1)
        .saturating_add(usize::from(extra > 0));
    ensure!(count <= MAX_IMAGES, "Too many images");
    let total = if saved.images.is_empty() {
        saved.pixels.len().saturating_add(extra)
    } else {
        saved
            .images
            .iter()
            .fold(extra, |sum, layer| sum.saturating_add(layer.indices.len()))
    };
    ensure!(total <= MAX_MEMBERSHIPS, "Too many image targets");
    Ok(())
}

fn same_request(first: &Request, second: &Request) -> bool {
    first.path == second.path
        && first.position == second.position
        && first.width == second.width
        && first.height == second.height
        && first.order == second.order
        && first.dry_run == second.dry_run
}

fn axis(start: u16, size: u32, limit: u32) -> Result<Range<u32>> {
    let origin = u32::from(start);
    let end = origin.checked_add(size).context("Placement overflow")?;
    ensure!(size > 0 && end <= limit, "Image outside canvas");
    Ok(origin..end)
}

struct Bounds {
    columns: Range<u32>,
    rows: Range<u32>,
}

impl Bounds {
    fn new(request: &Request, (width, height): Size, board: Size) -> Result<Self> {
        let (left, top) = request.position.context("Missing selected position")?;
        let area = width.saturating_mul(height);
        ensure!(usize::try_from(area)? <= MAX_OUTPUT, "Image too large");
        ensure!(
            request.width.is_none_or(|cols| cols == width)
                && request.height.is_none_or(|rows| rows == height)
                && !(request.width.is_some() && request.height.is_some()),
            "Invalid requested dimensions"
        );
        Ok(Self {
            columns: axis(left, width, board.0)?,
            rows: axis(top, height, board.1)?,
        })
    }

    fn check(&self, pixel: Pixel) -> Result<()> {
        ensure!(
            self.columns.contains(&u32::from(pixel.x)) && self.rows.contains(&u32::from(pixel.y)),
            "Target outside image"
        );
        Ok(())
    }
}

fn members(saved: &Checkpoint, layer: &Layer, owners: &mut [u16], ordinal: u16) -> Result<()> {
    ensure!(!layer.indices.is_empty(), "Empty image");
    layer.repair.validate(layer.indices.len())?;
    ensure!(
        layer.request.dry_run == saved.request.dry_run,
        "Mixed live and simulated targets"
    );
    let bounds = Bounds::new(&layer.request, layer.size, saved.board_size)?;
    for &index in &layer.indices {
        let owner = owners.get_mut(index).context("Invalid image index")?;
        ensure!(*owner != ordinal, "Duplicate image member");
        *owner = ordinal;
        bounds.check(*saved.pixels.get(index).context("Missing target")?)?;
    }
    Ok(())
}

fn membership(saved: &Checkpoint) -> Result<()> {
    let Some(first) = saved.images.first() else {
        let bounds = Bounds::new(&saved.request, saved.size, saved.board_size)?;
        return saved
            .pixels
            .iter()
            .try_for_each(|&pixel| bounds.check(pixel));
    };
    ensure!(
        first.size == saved.size && same_request(&first.request, &saved.request),
        "First image does not match the checkpoint"
    );
    // Last owner detects repeats within a layer without clearing a bitmap per image.
    let mut owners = vec![0; saved.pixels.len()];
    for (ordinal, layer) in (1..).zip(&saved.images) {
        members(saved, layer, &mut owners, ordinal)?;
    }
    ensure!(!owners.contains(&0), "Target has no image");
    Ok(())
}

fn area(saved: &Checkpoint) -> Result<usize> {
    let (width, height) = saved.board_size;
    let range = 1..=0x0001_0000;
    ensure!(
        range.contains(&width) && range.contains(&height),
        "Invalid canvas size"
    );
    let count = usize::try_from(width.saturating_mul(height))?;
    ensure!(count <= MAX_PIXELS, "Canvas too large");
    ensure!(
        (1..=count).contains(&saved.pixels.len()),
        "Invalid target count"
    );
    Ok(count)
}

fn identity(saved: &Checkpoint) -> Result<()> {
    ensure!(
        !saved.endpoint.trim().is_empty() && !saved.endpoint.contains(char::is_control),
        "Invalid checkpoint destination"
    );
    ensure!(
        !saved.author.trim().is_empty() && !saved.author.contains(char::is_control),
        "Invalid checkpoint author"
    );
    ensure!(
        saved.ends_at.len() <= 128 && !saved.ends_at.contains(char::is_control),
        "Invalid checkpoint event"
    );
    Ok(())
}

/// A bounded board lookup also detects duplicate coordinates, regardless of RGB.
pub(super) struct Coordinates {
    stride: usize,
    slots: Vec<u32>,
}

impl Coordinates {
    pub(super) fn checked(saved: &Checkpoint) -> Result<Self> {
        identity(saved)?;
        let count = area(saved)?;
        capacity(saved, 0)?;
        membership(saved)?;
        let mut lookup = Self {
            stride: usize::try_from(saved.board_size.0)?,
            slots: vec![0; count],
        };
        for (ordinal, &pixel) in (1..).zip(&saved.pixels) {
            let offset = lookup.offset(pixel);
            let slot = lookup.slots.get_mut(offset).context("Invalid coordinate")?;
            ensure!(*slot == 0, "Duplicate checkpoint coordinate");
            *slot = ordinal;
        }
        Ok(lookup)
    }

    fn offset(&self, pixel: Pixel) -> usize {
        usize::from(pixel.y)
            .saturating_mul(self.stride)
            .saturating_add(usize::from(pixel.x))
    }

    pub(super) fn get(&self, pixel: Pixel) -> Option<usize> {
        let ordinal = self.slots.get(self.offset(pixel))?;
        usize::try_from(ordinal.checked_sub(1)?).ok()
    }
}
