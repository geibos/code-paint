use anyhow::{Context as _, Result, ensure};
use model::{Board, Pixel};
use std::num::NonZeroU32;

/// Only the target's bounding box needs slots; transparent gaps have no index.
#[derive(Default)]
pub(super) struct Placement {
    left: u16,
    top: u16,
    width: usize,
    slots: Vec<Option<NonZeroU32>>,
}

fn bounds(pixels: &[Pixel]) -> Option<[u16; 4]> {
    let first = pixels.first()?;
    let (mut left, mut top) = (first.x, first.y);
    let (mut right, mut bottom) = (left, top);
    for pixel in pixels {
        left = left.min(pixel.x);
        top = top.min(pixel.y);
        right = right.max(pixel.x);
        bottom = bottom.max(pixel.y);
    }
    Some([left, top, right, bottom])
}

impl Placement {
    pub(super) fn new(pixels: &[Pixel], board: &Board) -> Result<Self> {
        let Some([left, top, right, bottom]) = bounds(pixels) else {
            return Ok(Self::default());
        };
        ensure!(
            board.index(right, bottom).is_some(),
            "Target outside canvas"
        );
        let width = usize::from(right.abs_diff(left)).saturating_add(1);
        let height = usize::from(bottom.abs_diff(top)).saturating_add(1);
        let area = width.checked_mul(height).context("Placement too large")?;
        Ok(Self {
            left,
            top,
            width,
            slots: vec![None; area],
        })
    }

    fn offset(&self, pixel: Pixel) -> Option<usize> {
        let column = usize::from(pixel.x.checked_sub(self.left)?);
        if column >= self.width {
            return None;
        }
        let row = usize::from(pixel.y.checked_sub(self.top)?);
        row.checked_mul(self.width)?.checked_add(column)
    }

    pub(super) fn insert(&mut self, pixel: Pixel, index: usize) -> Result<()> {
        let offset = self.offset(pixel).context("Target outside placement")?;
        let slot = self
            .slots
            .get_mut(offset)
            .context("Target outside placement")?;
        ensure!(slot.is_none(), "Duplicate target");
        let ordinal = u32::try_from(index)?
            .checked_add(1)
            .context("Too many targets")?;
        *slot = NonZeroU32::new(ordinal);
        Ok(())
    }

    pub(super) fn get(&self, pixel: Pixel) -> Option<usize> {
        let ordinal = self.slots.get(self.offset(pixel)?)?.as_ref()?.get();
        usize::try_from(ordinal.checked_sub(1)?).ok()
    }
}
