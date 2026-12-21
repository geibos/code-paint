//! A proposal can coexist with live work. A confirmed change drains the old
//! generation before touching index-based progress or installing a new one.
use super::{Prepared, Runtime, Saved, SavedJob};
use anyhow::{Context as _, Result, ensure};
use canvas::Client;
use model::{ImageControl, PaintMode, Phase, Request};
use std::sync::Arc;
use storage::{Checkpoint, Store};

pub(crate) struct Edit {
    client: Client,
    change: Change,
}

enum Change {
    Add(Box<Checkpoint>, PaintMode),
    Control(usize, ImageControl),
}

pub(crate) struct Edited {
    client: Client,
    checkpoint: SavedJob,
    warning: Option<String>,
}

impl Edit {
    fn save(self, store: &mut Store) -> Result<Saved> {
        let mut checkpoint = store.load()?.context("No saved collection")?;
        if matches!(self.change, Change::Control(0, ImageControl::Stop))
            && checkpoint.0.images.len() <= 1
        {
            store.finish()?;
            return Ok(Saved::Cleared);
        }
        let warning = if let Err(reason) = self.change.apply(&mut checkpoint) {
            checkpoint = store.load()?.context("Lost original collection")?;
            Some(format!("Image not changed: {reason}"))
        } else {
            store.replace_with_marks(&checkpoint.0, &checkpoint.1)?;
            None
        };
        Ok(Saved::Edited(Box::new(Edited {
            client: self.client,
            checkpoint,
            warning,
        })))
    }
}

impl Change {
    fn apply(self, (saved, marks): &mut SavedJob) -> Result<()> {
        match self {
            Self::Add(picture, mode) => saved.append_image(marks, *picture, mode),
            Self::Control(index, control) => saved.edit_image(marks, index, control),
        }
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Collection changes share the Runtime's existing operator and journal gates"
)]
impl Runtime {
    pub(crate) fn plan(&mut self, request: Request, mode: PaintMode) -> Result<()> {
        if self.view.phase != Phase::Running {
            return self.prepare_mode(request, mode);
        }
        ensure!(
            !self.view.adding && self.edit.is_none() && self.pending.is_empty(),
            "Another placement is pending"
        );
        ensure!(
            request.dry_run == self.view.dry_run,
            "Cannot mix Live and Dry Run"
        );
        let client = self.collection_client()?;
        self.view.adding = true;
        self.view.preview_id = self.view.preview_id.wrapping_add(1);
        self.view.preview_modes = vec![mode];
        self.view.preview = None;
        self.prepared = None;
        let _task = self.pending.spawn(Prepared::plan(client, request, mode));
        self.status("Preparing addition · existing tasks continue");
        Ok(())
    }

    fn collection_client(&self) -> Result<Client> {
        ensure!(
            self.view.phase == Phase::Running && !self.blocked(),
            "No active collection"
        );
        if !self.view.dry_run {
            self.ensure_rate_limit()?;
        }
        let pipe = self.pipeline.as_ref().context("Missing connection")?;
        ensure!(!pipe.finishing(), "Pass is finishing");
        Ok(pipe.client.clone())
    }

    pub(super) fn addition_ready(&mut self, proposal: Result<Prepared>) -> Result<()> {
        match proposal {
            Ok(next) if !next.config.read_only => {
                self.view.preview = Some(Arc::clone(&next.preview));
                self.prepared = Some(next);
                self.status("Review addition · existing tasks continue");
            }
            Ok(_) => return self.stop_canvas("Board closed while preparing addition"),
            Err(error) => {
                self.dismiss_addition();
                if canvas::forbidden(&error) {
                    return self.stop_canvas("Canvas HTTP 403");
                }
                if let Some(wait) = canvas::retry_after(&error) {
                    return self.backoff("Canvas HTTP 429 · rate limit", Some(wait));
                }
                self.status(format!("Cannot add: {}", super::placement_problem(&error)));
            }
        }
        Ok(())
    }

    pub(crate) fn dismiss_addition(&mut self) {
        self.view.adding = false;
        self.view.preview = None;
        self.view.preview_modes.clear();
        self.prepared = None;
        // Keep pending reads until their refusal or Retry-After has been handled.
    }

    pub(crate) fn append(&mut self, index: usize, token: u64) -> Result<()> {
        ensure!(
            self.view.adding && self.view.preview_id == token,
            "Expired placement"
        );
        self.accept_addition(index)
            .inspect_err(|_| self.dismiss_addition())
    }

    fn accept_addition(&mut self, index: usize) -> Result<()> {
        let client = self.collection_client()?;
        let change = self.freeze_addition(index)?;
        self.stage_edit(Edit { client, change })
    }

    fn freeze_addition(&mut self, index: usize) -> Result<Change> {
        let saved = self.job.as_ref().context("Missing job")?.saved();
        let next = self.prepared.as_mut().context("Placement not ready")?;
        ensure!(
            !next.config.read_only && next.config.ends_at == saved.ends_at,
            "Canvas changed"
        );
        ensure!(
            next.preview.request.dry_run == saved.request.dry_run,
            "Destination changed"
        );
        let mode = next.mode;
        let picture = next.checkpoint(index, &saved.author, saved.endpoint.clone())?;
        Ok(Change::Add(Box::new(picture), mode))
    }

    pub(crate) fn image_control(
        &mut self,
        index: usize,
        control: ImageControl,
        generation: u64,
    ) -> Result<()> {
        ensure!(
            !self.view.adding && self.pending.is_empty(),
            "Wait for the placement to close"
        );
        let client = self.collection_client()?;
        let job = self.job.as_ref().context("No active job")?;
        ensure!(job.generation() == generation, "Expired image selection");
        ensure!(index < job.saved().images.len().max(1), "Unknown image");
        self.stage_edit(Edit {
            client,
            change: Change::Control(index, control),
        })
    }

    fn stage_edit(&mut self, edit: Edit) -> Result<()> {
        self.pause(Phase::Paused)?;
        self.edit = Some(edit);
        self.status("Draining pending receipts before changing images");
        Ok(())
    }

    pub(crate) fn commit_edit(&mut self, edit: Edit) -> Result<()> {
        if self.blocked() || self.ensure_rate_limit().is_err() {
            self.status("Collection change cancelled · resume after the pause");
            return Ok(());
        }
        self.store.start(move |store| edit.save(store))?;
        self.preview_origin = Some((Phase::Stopped, self.view.dry_run));
        self.view.phase = Phase::Preparing;
        self.status("Saving collection");
        Ok(())
    }

    pub(crate) fn edited(&mut self, change: Edited) {
        if self.view.phase != Phase::Preparing || self.blocked() {
            self.view.resumable = true;
            return;
        }
        self.recovering = true;
        self.next_sync = Some("barrier · collection edit");
        let _task = self
            .pending
            .spawn(Prepared::refresh(change.client, change.checkpoint));
        if let Some(warning) = change.warning {
            self.status(warning);
        } else {
            self.status("Checking collection against Canvas");
        }
    }
}
