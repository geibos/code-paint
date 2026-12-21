use std::{borrow::Cow, cmp::Ordering, iter};

use anyhow::Result;
use fastrand::Rng;
use model::Board;

use crate::{Artwork, Dot, Origin, heat};

const LIMIT: usize = 5;
const PROBES: usize = 8 * 1024 * 1024;
const REGIONS: usize = 8;

type Span = (usize, usize);

#[derive(Clone, Copy)]
pub(super) struct Placement {
    pub origin: Origin,
    pub matched: usize,
    pub cost: f64,
}

impl Placement {
    fn compare(&self, other: &Self) -> Ordering {
        self.cost
            .total_cmp(&other.cost)
            .then_with(|| other.matched.cmp(&self.matched))
            .then_with(|| self.origin.1.cmp(&other.origin.1))
            .then_with(|| self.origin.0.cmp(&other.origin.0))
    }
}

fn score(board: &Board, dots: &[Dot], origin: Origin) -> Result<Placement> {
    let mut matched = 0_usize;
    let mut cost = 0.0;
    for dot in dots {
        let target = dot.over(board, origin)?;
        if target.pixel.rgb == target.background {
            matched = matched.saturating_add(1);
        } else {
            cost += f64::from(heat(board, target.index)).exp2();
        }
    }
    Ok(Placement {
        origin,
        matched,
        cost,
    })
}

// Inclusive subdivision preserves both edges even when a large board needs
// striding. One winner per region avoids five near-identical translations.
fn regions(last: usize) -> impl Iterator<Item = Span> {
    let size = last.saturating_add(1).div_ceil(REGIONS);
    (0..=last).step_by(size).map(move |start| {
        let end = start.saturating_add(size.saturating_sub(1));
        (start, last.min(end))
    })
}

fn offsets((start, end): Span, step: usize) -> impl Iterator<Item = usize> {
    (start..end).step_by(step).chain(iter::once(end))
}

fn sample(dots: &[Dot], origins: usize, step: usize) -> Cow<'_, [Dot]> {
    let trials = origins.div_ceil(step.saturating_mul(step));
    let budget = PROBES.div_euclid(trials).max(1);
    if dots.len() <= budget {
        return Cow::Borrowed(dots);
    }
    // Same stratified sample for all placements. Sample the visible list,
    // not the rectangle: sparse masks must still contribute to the score.
    let mut rng = Rng::with_seed(0x67cb_89d1);
    let chunks = dots.chunks(dots.len().div_ceil(budget));
    Cow::Owned(
        chunks
            .filter_map(|part| rng.choice(part).copied())
            .collect(),
    )
}

fn regional_best(
    board: &Board,
    probes: &[Dot],
    (rows, cols): (Span, Span),
    step: usize,
) -> Result<Option<Placement>> {
    let mut best: Option<Placement> = None;
    for row in offsets(rows, step) {
        for col in offsets(cols, step) {
            let origin = (col.try_into()?, row.try_into()?);
            let candidate = score(board, probes, origin)?;
            if best.is_none_or(|current| candidate.compare(&current).is_lt()) {
                best = Some(candidate);
            }
        }
    }
    Ok(best)
}

fn shortlist(board: &Board, dots: &[Dot], right: usize, bottom: usize) -> Result<Vec<Placement>> {
    let origins = right
        .saturating_add(1)
        .saturating_mul(bottom.saturating_add(1));
    let step = origins.div_ceil(1024 * 1024).isqrt().max(1);
    let probes = sample(dots, origins, step);
    let mut winners = Vec::new();
    for rows in regions(bottom) {
        for cols in regions(right) {
            winners.extend(regional_best(board, &probes, (rows, cols), step)?);
        }
    }
    winners.sort_unstable_by(Placement::compare);
    if probes.len() != dots.len() {
        refine(board, dots, &mut winners)?;
    }
    winners.truncate(LIMIT);
    Ok(winners)
}

fn refine(board: &Board, dots: &[Dot], winners: &mut Vec<Placement>) -> Result<()> {
    // Approximation is only for shortlisting. Never show an extrapolated
    // cost or match count, even for extremely large jobs.
    winners.truncate(PROBES.div_euclid(dots.len()).max(LIMIT));
    for winner in winners.iter_mut() {
        *winner = score(board, dots, winner.origin)?;
    }
    winners.sort_unstable_by(Placement::compare);
    Ok(())
}

pub(super) fn placements(
    image: &Artwork,
    board: &Board,
    position: Option<Origin>,
) -> Result<Vec<Placement>> {
    if let Some(origin) = position {
        return Ok(vec![score(board, &image.dots, origin)?]);
    }
    let right = usize::try_from(board.width.abs_diff(image.width))?;
    let bottom = usize::try_from(board.height.abs_diff(image.height))?;
    shortlist(board, &image.dots, right, bottom)
}
