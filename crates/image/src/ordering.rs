use std::cmp::Reverse;

use fastrand::Rng;
use model::{Board, Order, Pixel};

use crate::{Artwork, Origin, Size, heat};

// Start at the coarsest power-of-two grid with more than one point,
// then halve the spacing. A fixed stride can isolate one costly corner.
fn level((width, height): Size, col: u16, row: u16) -> u32 {
    let span = width.max(height).saturating_sub(1);
    let coarsest = span.checked_ilog2().unwrap_or_default();
    (col | row).trailing_zeros().min(coarsest)
}

fn radius((width, height): Size, col: u16, row: u16) -> u64 {
    // Doubled coordinates preserve the half-pixel center of even dimensions.
    let horizontal = (2 * u32::from(col)).abs_diff(width.saturating_sub(1));
    let vertical = (2 * u32::from(row)).abs_diff(height.saturating_sub(1));
    u64::from(horizontal)
        .pow(2)
        .saturating_add(u64::from(vertical).pow(2))
}

// Compute the geometric order just once, even when returning five plans.
pub(super) fn arrange(image: &mut Artwork) {
    let size = (image.width, image.height);
    match image.order {
        Order::Scanline => (), // decoded in row-major order
        Order::Progressive => image
            .dots
            .sort_by_key(|dot| Reverse(level(size, dot.col, dot.row))),
        Order::Center => image.dots.sort_by_key(|dot| radius(size, dot.col, dot.row)),
        Order::Random => Rng::with_seed(0x32d2_5419).shuffle(&mut image.dots),
    }
}

fn stage(image: &Artwork, (left, top): Origin, pixel: Pixel) -> u64 {
    let size = (image.width, image.height);
    let col = pixel.x.abs_diff(left);
    let row = pixel.y.abs_diff(top);
    match image.order {
        Order::Progressive => u64::from(level(size, col, row)),
        Order::Center => radius(size, col, row),
        Order::Scanline | Order::Random => u64::from(row),
    }
}

pub(super) fn prefer_cheap(image: &Artwork, board: &Board, pixels: &mut [Pixel], origin: Origin) {
    if board.heat.is_none() {
        return;
    }
    let sort = |group: &mut [Pixel]| {
        group.sort_by_key(|pixel| {
            board
                .index(pixel.x, pixel.y)
                .map(|index| heat(board, index))
        });
    };
    if image.order == Order::Random {
        pixels.chunks_mut(256).for_each(sort);
    } else {
        let same = |first: &Pixel, next: &Pixel| {
            stage(image, origin, *first) == stage(image, origin, *next)
        };
        pixels.chunk_by_mut(same).for_each(sort);
    }
}
