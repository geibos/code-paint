//! Local image preparation and placement for a single board snapshot.

mod decode;
mod ordering;
mod placement;

use anyhow::{Context as _, Result};
use image::{Rgb, RgbImage, imageops};
use model::{Board, Candidate, Order, Pixel, Preview, Request};

use placement::{Placement, placements};

type Origin = (u16, u16);
type Size = (u32, u32);
type Targets = Vec<Pixel>;
type Thumbnails = (Board, Board);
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

/// Preview local placements without allocating full target lists.
/// Auto ranks a bounded sample; without heat, only matches guide selection.
///
/// # Errors
/// Returns an error for invalid input, unreasonable sizes or an out-of-bounds placement.
pub fn prepare(req: &Request, board: &Board) -> Result<Preview> {
    render(req, board, None)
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
    let mut pixels = Vec::with_capacity(image.dots.len());
    for dot in &image.dots {
        pixels.push(dot.over(board, origin)?.pixel);
    }
    ordering::prefer_cheap(&image, board, &mut pixels, origin);
    Ok(pixels)
}

/// Decode once, returning up to five previews and their corresponding frozen RGB lists.
/// Starting a job from a preview should use its paired list, not reopen the source.
///
/// # Errors
/// Returns the same validation and decoding errors as [`prepare`].
pub fn plan(req: &Request, board: &Board) -> Result<Plan> {
    let mut lists = Vec::new();
    let preview = render(req, board, Some(&mut lists))?;
    Ok((preview, lists))
}

fn render(req: &Request, board: &Board, mut lists: Option<&mut Vec<Targets>>) -> Result<Preview> {
    let mut image = decode::load(req, board, req.position)?;
    let ranked = placements(&image, board, req.position)?;
    if lists.is_some() {
        ordering::arrange(&mut image);
    }
    let mut candidates = Vec::with_capacity(ranked.len());
    for place in ranked {
        candidates.push(image.preview(board, place, lists.as_deref_mut())?);
    }
    Ok(Preview {
        request: req.clone(),
        width: image.width,
        height: image.height,
        candidates,
        heat_known: board.heat.is_some(),
    })
}

impl Artwork {
    fn preview(
        &self,
        board: &Board,
        place: Placement,
        lists: Option<&mut Vec<Targets>>,
    ) -> Result<Candidate> {
        let mut pixels = lists.as_ref().map(|_| Vec::with_capacity(self.dots.len()));
        let (background, preview) = self.paint(board, place.origin, pixels.as_mut())?;
        if let (Some(output), Some(mut frozen)) = (lists, pixels) {
            ordering::prefer_cheap(self, board, &mut frozen, place.origin);
            output.push(frozen);
        }
        Ok(Candidate {
            x: place.origin.0,
            y: place.origin.1,
            total: self.dots.len(),
            matched: place.matched,
            cost: place.cost,
            background,
            preview,
        })
    }

    fn crop(&self, board: &Board, (left, top): Origin) -> Result<RgbImage> {
        let mut crop = RgbImage::new(self.width, self.height);
        let stride = usize::try_from(board.width)?;
        let rows = board.rgb.chunks_exact(stride).skip(usize::from(top));
        for (dest, row) in crop.rows_mut().zip(rows) {
            for (pixel, color) in dest.zip(row.iter().skip(usize::from(left))) {
                pixel.0 = *color;
            }
        }
        Ok(crop)
    }

    fn paint(
        &self,
        board: &Board,
        origin: Origin,
        mut pixels: Option<&mut Targets>,
    ) -> Result<Thumbnails> {
        let mut crop = self.crop(board, origin)?;
        let background = thumbnail(&crop);
        for dot in &self.dots {
            let pixel = dot.over(board, origin)?.pixel;
            crop.put_pixel(u32::from(dot.col), u32::from(dot.row), Rgb(pixel.rgb));
            if let Some(frozen) = &mut pixels {
                frozen.push(pixel);
            }
        }
        Ok((background, thumbnail(&crop)))
    }
}

const SIDE: u32 = 128;

fn thumb_size(axis: u32, extent: u32) -> u32 {
    axis.saturating_mul(SIDE)
        .saturating_add(extent >> 1)
        .div_euclid(extent)
        .max(1)
}

fn thumbnail(crop: &RgbImage) -> Board {
    let extent = crop.width().max(crop.height());
    let small;
    let source = if extent > SIDE {
        small = imageops::thumbnail(
            crop,
            thumb_size(crop.width(), extent),
            thumb_size(crop.height(), extent),
        );
        &small
    } else {
        crop
    };
    Board {
        width: source.width(),
        height: source.height(),
        rgb: source.pixels().map(|pixel| pixel.0).collect(),
        heat: None,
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
