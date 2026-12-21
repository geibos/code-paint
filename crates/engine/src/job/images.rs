use super::{Point, Route};
use anyhow::{Context as _, Result, ensure};
use model::{Board, ImageState, ImageStatus, PaintMode};
use std::collections::{BTreeSet, VecDeque};
use storage::{Checkpoint, Layer, Mark, RepairProgress, RepairTerminal};

// A contiguous reverse index keeps a WS update proportional to the number of
// images actually sharing that coordinate. Single images need no index at all.
#[derive(Default)]
pub(super) struct Owners {
    offsets: Vec<u32>,
    layers: Vec<u16>,
}

impl Owners {
    pub(super) fn new(saved: &Checkpoint) -> Result<Self> {
        let count = saved.pixels.len();
        if let [layer] = saved.images.as_slice() {
            ensure!(layer.indices.len() == count, "Incomplete target list");
            return Ok(Self {
                offsets: Vec::new(),
                layers: vec![0],
            });
        }
        let mut offsets = Self::offsets(saved, count)?;
        let total = offsets.last().copied().context("Missing offsets")?;
        let mut layers = vec![0; usize::try_from(total)?];
        for (owner, layer) in saved.images.iter().enumerate().rev() {
            for &index in &layer.indices {
                let cursor = offsets.get_mut(index).context("Invalid image index")?;
                *cursor = cursor.saturating_sub(1);
                let slot = usize::try_from(*cursor)?;
                *layers.get_mut(slot).context("Missing image slot")? = u16::try_from(owner)?;
            }
        }
        Ok(Self { offsets, layers })
    }

    fn offsets(saved: &Checkpoint, count: usize) -> Result<Vec<u32>> {
        let mut offsets = vec![0_u32; count];
        for layer in &saved.images {
            for &index in &layer.indices {
                let slot = offsets.get_mut(index).context("Invalid image index")?;
                *slot = slot.saturating_add(1);
            }
        }
        let mut total = 0_u32;
        for slot in &mut offsets {
            ensure!(*slot != 0, "Target without an image");
            total = total.checked_add(*slot).context("Too many memberships")?;
            *slot = total;
        }
        offsets.push(total);
        Ok(offsets)
    }

    pub(super) fn get(&self, index: usize) -> impl Iterator<Item = usize> {
        self.members(index).iter().copied().map(usize::from)
    }

    fn members(&self, index: usize) -> &[u16] {
        if self.offsets.is_empty() {
            return &self.layers;
        }
        let Some(&[start, end]) = self.offsets.get(index..=index.saturating_add(1)) else {
            return &[];
        };
        let (Ok(first), Ok(stop)) = (usize::try_from(start), usize::try_from(end)) else {
            return &[];
        };
        self.layers.get(first..stop).unwrap_or_default()
    }
}

fn label(layer: &Layer) -> String {
    let file = layer
        .request
        .path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    let (left, top) = layer.request.position.unwrap_or_default();
    let (width, height) = layer.size;
    let mut name = format!("{file} {width}x{height} @ {left},{top}");
    name.retain(|character| !character.is_control());
    name
}

fn status(layer: &Layer) -> ImageStatus {
    ImageStatus {
        name: label(layer),
        mode: layer.mode,
        total: layer.indices.len(),
        state: match layer.repair.terminal {
            _ if layer.paused => ImageState::Paused,
            Some(RepairTerminal::Finished) => ImageState::Finished,
            Some(RepairTerminal::Incomplete) => ImageState::Incomplete,
            None => ImageState::Queued,
        },
        ..ImageStatus::default()
    }
}

pub(super) fn preview(saved: &Checkpoint, marks: &[Mark], board: &Board) -> Vec<ImageStatus> {
    let summary = |layer: &Layer| {
        let mut image = status(layer);
        for &index in &layer.indices {
            if saved
                .pixels
                .get(index)
                .is_some_and(|&pixel| board.matches(pixel))
            {
                image.matching = image.matching.saturating_add(1);
                continue;
            }
            let pending = |&mark| Point::default().reconcile(mark) == Mark::Unresolved;
            if marks.get(index).is_some_and(pending) {
                image.unresolved = image.unresolved.saturating_add(1);
            }
        }
        image
    };
    saved.images.iter().map(summary).collect()
}

pub(super) struct Image {
    status: ImageStatus,
    initial: usize,
    // Only the targets in this finite repair round. A new concurrent Defend
    // loss must not keep a completed round waiting forever.
    round: BTreeSet<usize>,
    corrections: VecDeque<usize>,
    progress: RepairProgress,
}

impl Image {
    pub(super) fn new(layer: &Layer, points: &[Point]) -> Self {
        let mut image = Self {
            status: status(layer),
            initial: 0,
            round: BTreeSet::new(),
            corrections: VecDeque::new(),
            progress: layer.repair,
        };
        for point in layer.indices.iter().filter_map(|&index| points.get(index)) {
            if point.mark == Mark::Open && point.route != Route::Restored {
                image.initial = image.initial.saturating_add(1);
            }
            if point.mark == Mark::Unresolved {
                image.status.unresolved = image.status.unresolved.saturating_add(1);
            }
            if point.matching {
                image.status.matching = image.status.matching.saturating_add(1);
            }
        }
        image
    }

    pub(super) const fn progress(&self) -> RepairProgress {
        self.progress
    }

    pub(super) fn retry(&mut self, layer: &Layer, points: &[Point]) {
        *self = Self::new(layer, points);
        self.progress = RepairProgress::default();
        self.status.state = ImageState::Queued;
    }

    pub(super) const fn status(&self) -> &ImageStatus {
        &self.status
    }

    pub(super) const fn corrections(&mut self) -> &mut VecDeque<usize> {
        &mut self.corrections
    }

    pub(super) fn maintaining(&self) -> bool {
        self.defending()
            || (self.status.mode == PaintMode::Repair
                && matches!(
                    self.status.state,
                    ImageState::Drawing | ImageState::Checking | ImageState::Repairing
                ))
    }

    pub(super) fn track(&mut self, index: usize) {
        let _ = self.round.insert(index);
    }

    pub(super) const fn observe(&mut self, point: &Point) {
        let count = self.status.matching;
        self.status.matching = if point.matching {
            count.saturating_add(1)
        } else {
            count.saturating_sub(1)
        };
    }

    pub(super) fn activate(&mut self, foreground: Option<usize>) -> bool {
        self.settle();
        if self.status.state != ImageState::Queued || (foreground.is_some() && self.initial > 0) {
            return false;
        }
        self.status.state = ImageState::Drawing;
        self.progress.started = true;
        true
    }

    pub(super) fn start(&mut self, index: usize, point: &mut Point) -> bool {
        match point.route {
            Route::Dormant => point.route = Route::First,
            Route::Restored if self.status.mode != PaintMode::Once => {
                point.route = Route::Rework;
                if self.status.mode == PaintMode::Repair {
                    self.track(index);
                }
            }
            Route::First | Route::Rework | Route::Restored => return false,
        }
        true
    }

    pub(super) fn record(&mut self, index: usize, point: &Point, old: Mark) {
        if old == Mark::Unresolved {
            self.status.unresolved = self.status.unresolved.saturating_sub(1);
        }
        if point.mark == Mark::Unresolved {
            self.status.unresolved = self.status.unresolved.saturating_add(1);
        }
        if matches!(
            point.mark,
            Mark::Accepted | Mark::Matched | Mark::Unresolved
        ) {
            let _ = self.round.remove(&index);
            if point.route == Route::First {
                self.initial = self.initial.saturating_sub(1);
            }
        }
    }

    pub(super) fn defending(&self) -> bool {
        self.status.mode == PaintMode::Defend
            && self.progress.started
            && self.status.state != ImageState::Paused
    }

    pub(super) fn settle(&mut self) {
        if self.status.state == ImageState::Drawing && self.initial == 0 {
            self.status.state = match self.status.mode {
                PaintMode::Once if self.status.unresolved > 0 => ImageState::Incomplete,
                PaintMode::Once => ImageState::Finished,
                PaintMode::Repair => ImageState::Repairing,
                PaintMode::Defend => ImageState::Defending,
            };
        }
        if self.status.state == ImageState::Repairing && self.round.is_empty() {
            self.status.state = ImageState::Checking;
        }
        if self.status.state == ImageState::Finished {
            self.progress.terminal = Some(RepairTerminal::Finished);
        }
        if self.status.state == ImageState::Incomplete {
            self.progress.terminal = Some(RepairTerminal::Incomplete);
        }
    }

    pub(super) fn check_round(&mut self) {
        let current = self.status.matching;
        if current == self.status.total {
            self.status.state = ImageState::Finished;
            return;
        }
        if self.progress.best.is_none_or(|previous| current > previous) {
            self.progress.best = Some(current);
            self.progress.stalled = 0;
        } else {
            self.progress.stalled = self.progress.stalled.saturating_add(1);
        }
        self.status.state = if self.progress.stalled >= 3 {
            ImageState::Incomplete
        } else {
            ImageState::Repairing
        };
    }
}
