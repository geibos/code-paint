use super::{
    Checkpoint, Layer, Mark, RepairProgress, RepairTerminal,
    validation::{Coordinates, capacity},
};
use anyhow::{Context as _, Result, ensure};
use model::{ImageControl, PaintMode, Pixel, Request};

impl Layer {
    fn new(request: Request, size: (u32, u32), mode: PaintMode, indices: Vec<usize>) -> Self {
        Self {
            request,
            size,
            mode,
            paused: false,
            indices,
            repair: RepairProgress::default(),
        }
    }
}

impl Checkpoint {
    /// Verify the stored identities, placements, coordinates and memberships.
    /// A plain target is validated as a single image before its first edit.
    ///
    /// # Errors
    /// Rejects invalid metadata, inconsistent layers and oversized collections.
    pub fn validate(&self) -> Result<()> {
        Coordinates::checked(self).map(drop)
    }

    pub(super) fn check_marks(&self, marks: &[Mark]) -> Result<()> {
        ensure!(
            marks.len() == self.pixels.len(),
            "Checkpoint length mismatch"
        );
        Ok(())
    }

    /// Give a newly frozen single target its policy. Existing layers stay intact.
    pub fn start_image(&mut self, mode: PaintMode) {
        if self.images.is_empty() {
            let indices = (0..self.pixels.len()).collect();
            self.images
                .push(Layer::new(self.request.clone(), self.size, mode, indices));
        }
    }

    /// Attach one frozen image, sharing equal targets and their existing progress.
    ///
    /// # Errors
    /// Rejects invalid targets, incompatible jobs and conflicting colors without
    /// changing either the manifest or the marks.
    pub fn append_image(
        &mut self,
        marks: &mut Vec<Mark>,
        other: Self,
        mode: PaintMode,
    ) -> Result<()> {
        self.check_marks(marks)?;
        let indices = self.plan(&other)?;
        self.start_image(PaintMode::Once);
        if mode == PaintMode::Once && !other.request.dry_run {
            revisit(marks, &indices);
        }
        for (pixel, &index) in other.pixels.into_iter().zip(&indices) {
            if index == self.pixels.len() {
                self.pixels.push(pixel);
            }
        }
        marks.resize(self.pixels.len(), Mark::Open);
        self.images
            .push(Layer::new(other.request, other.size, mode, indices));
        Ok(())
    }

    fn plan(&self, other: &Self) -> Result<Vec<usize>> {
        ensure!(other.images.is_empty(), "Expected one new image");
        ensure!(
            other.endpoint == self.endpoint
                && other.ends_at == self.ends_at
                && other.board_size == self.board_size
                && other.author == self.author
                && other.request.dry_run == self.request.dry_run,
            "Images must share the canvas, event, author and live or dry-run mode"
        );
        capacity(self, other.pixels.len())?;
        other.validate()?;
        let lookup = Coordinates::checked(self)?;
        indices(&lookup, &self.pixels, &other.pixels)
    }

    /// Pause, resume, retry or remove one image. The last image requires finishing the job.
    ///
    /// # Errors
    /// Invalid checkpoints, mismatched marks and invalid selections leave both inputs unchanged.
    pub fn edit_image(
        &mut self,
        marks: &mut Vec<Mark>,
        index: usize,
        control: ImageControl,
    ) -> Result<()> {
        self.check_marks(marks)?;
        ensure!(index < self.images.len().max(1), "Unknown image");
        self.validate()?;
        match control {
            ImageControl::Stop => self.remove(marks, index),
            ImageControl::Retry => self.retry(marks, index),
            ImageControl::Pause | ImageControl::Resume => {
                self.start_image(PaintMode::Once);
                let layer = self.images.get_mut(index).context("Unknown image")?;
                layer.paused = control == ImageControl::Pause;
                Ok(())
            }
        }
    }

    fn retry(&mut self, marks: &mut [Mark], index: usize) -> Result<()> {
        if let Some(layer) = self.images.get(index) {
            ensure!(retryable(layer, marks), "Image is not awaiting a retry");
        } else {
            ensure!(marks.contains(&Mark::Unresolved), "No unresolved targets");
            self.start_image(PaintMode::Once);
        }
        let image = self.images.get_mut(index).context("Unknown image")?;
        for &member in &image.indices {
            if let Some(mark @ Mark::Unresolved) = marks.get_mut(member) {
                *mark = Mark::Open;
            }
        }
        image.repair = RepairProgress::default();
        Ok(())
    }

    fn remove(&mut self, marks: &mut Vec<Mark>, index: usize) -> Result<()> {
        ensure!(self.images.len() > 1, "Finish the last image instead");
        let mapping = survivors(self, index)?;
        let _ = self.images.remove(index);
        for layer in &mut self.images {
            for member in &mut layer.indices {
                *member = *mapping.get(*member).context("Invalid image member")?;
            }
        }
        compact(&mut self.pixels, &mapping);
        compact(marks, &mapping);
        if index == 0 {
            let first = self.images.first().context("Missing first image")?;
            self.request.clone_from(&first.request);
            self.size = first.size;
        }
        Ok(())
    }
}

fn indices(lookup: &Coordinates, current: &[Pixel], incoming: &[Pixel]) -> Result<Vec<usize>> {
    let mut next = current.len()..;
    let mut planned = Vec::with_capacity(incoming.len());
    for &pixel in incoming {
        let index = if let Some(shared) = lookup.get(pixel) {
            ensure!(
                current.get(shared) == Some(&pixel),
                "Conflicting colors at ({}, {})",
                pixel.x,
                pixel.y
            );
            shared
        } else {
            next.next().context("Too many targets")?
        };
        planned.push(index);
    }
    Ok(planned)
}

fn retryable(layer: &Layer, marks: &[Mark]) -> bool {
    if layer.paused || layer.mode == PaintMode::Defend {
        return false;
    }
    match layer.repair.terminal {
        Some(RepairTerminal::Finished) => false,
        Some(RepairTerminal::Incomplete) => true,
        None => layer
            .indices
            .iter()
            .any(|&index| marks.get(index) == Some(&Mark::Unresolved)),
    }
}

// An explicit new Once is distinct from background work left by another
// owner. Neither a pending intent nor an exhausted retry is a receipt.
fn revisit(marks: &mut [Mark], indices: &[usize]) {
    for &index in indices {
        if let Some(mark @ (Mark::Matched | Mark::Accepted | Mark::Rework { .. })) =
            marks.get_mut(index)
        {
            *mark = Mark::Revisit;
        }
    }
}

fn survivors(saved: &Checkpoint, removed: usize) -> Result<Vec<usize>> {
    let mut mapping = vec![usize::MAX; saved.pixels.len()];
    for (number, layer) in saved.images.iter().enumerate() {
        if number != removed {
            for &index in &layer.indices {
                *mapping.get_mut(index).context("Invalid image member")? = 0;
            }
        }
    }
    let retained = mapping.iter_mut().filter(|slot| **slot != usize::MAX);
    for (next, slot) in retained.enumerate() {
        *slot = next;
    }
    Ok(mapping)
}

fn compact<Element>(list: &mut Vec<Element>, mapping: &[usize]) {
    let mut slots = mapping.iter();
    list.retain(|_| slots.next().is_some_and(|&slot| slot != usize::MAX));
}
