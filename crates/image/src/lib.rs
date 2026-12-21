//! Local image preparation and placement for a single board snapshot.

mod decode;
mod ordering;
mod placement;

use anyhow::{Context as _, Result};
use model::{Board, Candidate, Order, Pixel, Preview, Request};

use placement::placements;

type Origin = (u16, u16);
type Size = (u32, u32);
type Targets = Vec<Pixel>;
type Proposal = (Preview, Artwork);
type Plan = (Preview, Vec<Targets>);

struct Artwork {
    width: u32,
    height: u32,
    dots: Vec<Dot>,
    order: Order,
}

#[derive(Clone, Copy)]
struct Dot {
    col: u16,
    row: u16,
    rgba: [u8; 4],
}

struct Composite {
    pixel: Pixel,
    background: [u8; 3],
    index: usize,
}

impl Dot {
    fn over(self, board: &Board, (left, top): Origin) -> Result<Composite> {
        let col = left.checked_add(self.col).context("Column overflow")?;
        let row = top.checked_add(self.row).context("Row overflow")?;
        let index = board.index(col, row).context("Target outside board")?;
        let background = *board.rgb.get(index).context("Missing background")?;
        let pixel = Pixel {
            x: col,
            y: row,
            rgb: self.mix(background),
        };
        Ok(Composite {
            pixel,
            background,
            index,
        })
    }

    fn mix(self, [under_red, under_green, under_blue]: [u8; 3]) -> [u8; 3] {
        let [red, green, blue, alpha] = self.rgba;
        if alpha == 255 {
            return [red, green, blue];
        }
        [
            blend(red, under_red, alpha),
            blend(green, under_green, alpha),
            blend(blue, under_blue, alpha),
        ]
    }
}

fn blend(foreground: u8, background: u8, alpha: u8) -> u8 {
    // Complementary weights bound the numerator by 255² + 127.
    let front = u16::from(foreground).saturating_mul(u16::from(alpha));
    let back = u16::from(background).saturating_mul(u16::from(!alpha));
    let sum = front.saturating_add(back).saturating_add(127);
    u8::try_from(sum.div_euclid(255)).unwrap_or(u8::MAX)
}

fn heat(board: &Board, index: usize) -> u8 {
    board
        .heat
        .as_ref()
        .and_then(|map| map.get(index))
        .copied()
        .unwrap_or_default()
}

/// Estimate local placements without allocating full target lists.
/// Auto ranks a bounded sample; without heat, only matches guide selection.
///
/// # Errors
/// Returns an error for invalid input, unreasonable sizes or an out-of-bounds placement.
pub fn prepare(req: &Request, board: &Board) -> Result<Preview> {
    let (preview, _) = propose(req, board)?;
    Ok(preview)
}

/// Freeze the full ordered target list for an explicit origin, overriding `req.position`.
/// Already matching colors are retained; fully transparent pixels are omitted.
///
/// # Errors
/// Returns an error if the image cannot be prepared at `(left, top)`.
pub fn targets(req: &Request, board: &Board, left: u16, top: u16) -> Result<Vec<Pixel>> {
    let origin = (left, top);
    let mut image = decode::load(req, board, Some(origin))?;
    ordering::arrange(&mut image);
    image.freeze(board, origin)
}

/// Decode once, returning up to five placements and their corresponding frozen RGB lists.
/// Starting a job should use the selected list, not reopen the source.
///
/// # Errors
/// Returns the same validation and decoding errors as [`prepare`].
pub fn plan(req: &Request, board: &Board) -> Result<Plan> {
    let (preview, mut image) = propose(req, board)?;
    ordering::arrange(&mut image);
    let mut lists = Vec::with_capacity(preview.candidates.len());
    for candidate in &preview.candidates {
        lists.push(image.freeze(board, (candidate.x, candidate.y))?);
    }
    Ok((preview, lists))
}

fn propose(req: &Request, board: &Board) -> Result<Proposal> {
    let image = decode::load(req, board, req.position)?;
    let candidates = placements(&image, board, req.position)?
        .into_iter()
        .map(|place| Candidate {
            x: place.origin.0,
            y: place.origin.1,
            total: image.dots.len(),
            matched: place.matched,
            cost: place.cost,
        })
        .collect();
    let preview = Preview {
        request: req.clone(),
        width: image.width,
        height: image.height,
        candidates,
        heat_known: board.heat.is_some(),
    };
    Ok((preview, image))
}

impl Artwork {
    fn freeze(&self, board: &Board, origin: Origin) -> Result<Targets> {
        let mut pixels = Vec::with_capacity(self.dots.len());
        for dot in &self.dots {
            pixels.push(dot.over(board, origin)?.pixel);
        }
        ordering::prefer_cheap(self, board, &mut pixels, origin);
        Ok(pixels)
    }
}

#[cfg(test)]
mod tests {
    use super::blend;

    #[test]
    fn blends_round_to_nearest_without_changing_endpoints() {
        assert_eq!(blend(255, 0, 128), 128, "half intensity rounds up");
        assert_eq!(blend(0, 255, 128), 127, "background uses inverse alpha");
        assert_eq!(blend(207, 114, 0), 114, "transparent keeps background");
        assert_eq!(blend(207, 114, 255), 207, "opaque keeps original");
        assert_eq!(blend(255, 255, 4), 255, "no overflow when both are white");
    }
}
