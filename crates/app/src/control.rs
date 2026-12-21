use crate::{
    author,
    paint::{Pipeline, Saved},
    prepare::Prepared,
    runtime::Runtime,
};
use anyhow::{Context as _, Error, Result, ensure};
use engine::Metrics;
use model::{Action, Order, PaintMode, Phase};
use std::time::{Duration, Instant};
use storage::Checkpoint;

pub(crate) fn destination(saved: &Checkpoint) -> String {
    let mode = if saved.request.dry_run {
        "Dry Run"
    } else {
        "Live"
    };
    format!("{mode} · {}", saved.endpoint)
}

pub(crate) fn describe(saved: &Checkpoint) -> Result<String> {
    let (left, top) = saved
        .request
        .position
        .context("Missing selected position")?;
    let order = match saved.request.order {
        Order::Progressive => "Progressive",
        Order::Scanline => "Scanline",
        Order::Center => "Center",
        Order::Random => "Random",
    };
    let path = &saved.request.path;
    let file = path.file_name().unwrap_or_default().to_string_lossy();
    Ok(format!(
        "{file} · {}×{} at {left},{top} · {order} · {}",
        saved.size.0, saved.size.1, saved.author
    ))
}

impl Runtime {
    pub(crate) async fn action(&mut self, action: Action) -> Result<()> {
        ensure!(
            self.edit.is_none() || matches!(action, Action::Stop | Action::Pause | Action::Quit),
            "Waiting for the previous image change"
        );
        self.check_receipts(&action)?;
        if matches!(action, Action::Calibrate) {
            return self.calibrate(None);
        }
        ensure!(
            self.view.coordinator,
            "Only the coordinator can change jobs"
        );
        if matches!(action, Action::Join) {
            return self.join_worker().await;
        }
        ensure!(!self.conflict, "Resolve coordinator conflict first");
        self.operator_action(action)
    }

    fn check_receipts(&self, action: &Action) -> Result<()> {
        if self.view.phase != Phase::Running
            && matches!(
                action,
                Action::Prepare(_)
                    | Action::Plan { .. }
                    | Action::Resume
                    | Action::Retry
                    | Action::Finish
                    | Action::Join
                    | Action::Calibrate
            )
        {
            ensure!(
                !self.drain_writes(),
                "Waiting for Canvas receipts or local journal"
            );
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep the exhaustive operator command dispatch in one match"
    )]
    fn operator_action(&mut self, action: Action) -> Result<()> {
        match action {
            Action::Prepare(request) => self.plan(request, PaintMode::Once),
            Action::Plan { request, mode } => self.plan(request, mode),
            Action::Append {
                candidate,
                preview_id,
            } => self.append(candidate, preview_id),
            Action::Image {
                index,
                control,
                generation,
            } => self.image_control(index, control, generation),
            Action::Start {
                candidate,
                confirmed,
                replace,
            } => self.start(candidate, confirmed, replace),
            Action::SetName(raw) => self.set_name(&raw),
            Action::Pause => self.pause_job(),
            Action::Stop => self.stop_job(),
            Action::Resume => self.resume_job(),
            Action::Retry => self.retry_job(),
            Action::Finish => self.finish_job(),
            Action::CancelPreview => self.cancel_preview(),
            Action::Quit | Action::Calibrate | Action::Join => Ok(()),
        }
    }

    fn set_name(&mut self, raw: &str) -> Result<()> {
        let chosen = author(raw).map_err(Error::msg)?;
        self.store.author(&chosen);
        self.view.author = chosen;
        if let Some((saved, _)) = self.prepared.as_ref().and_then(Prepared::saved) {
            self.status(format!(
                "Resume: original author {} · new name set for next job",
                saved.author
            ));
        } else {
            self.status("Artist name set for the next job");
        }
        Ok(())
    }

    fn pause_job(&mut self) -> Result<()> {
        ensure!(
            self.view.phase == Phase::Running
                || self.pause_until.is_some()
                || self.recovering
                || self.edit.is_some(),
            "Not running"
        );
        self.pause(Phase::Paused)?;
        self.status("Paused · resume to refresh the board");
        Ok(())
    }

    fn stop_job(&mut self) -> Result<()> {
        ensure!(
            matches!(
                self.view.phase,
                Phase::Running | Phase::Preparing | Phase::Paused | Phase::Ready
            ),
            "No active job"
        );
        self.pause(Phase::Stopped)?;
        self.status("Stopped · no new submissions");
        Ok(())
    }

    pub(crate) fn resume_job(&mut self) -> Result<()> {
        ensure!(
            matches!(
                self.view.phase,
                Phase::Stopped | Phase::Idle | Phase::Paused
            ),
            "Cannot resume in this state"
        );
        self.pause_until = None;
        self.recovering = false;
        self.retries = 0;
        self.prepare_saved()
    }

    fn retry_job(&mut self) -> Result<()> {
        ensure!(
            self.view.phase == Phase::Finished,
            "Complete this pass before retrying"
        );
        if !self.view.dry_run {
            self.ensure_rate_limit()?;
        }
        let job = self.job.as_mut().context("Missing job")?;
        ensure!(job.unresolved() > 0, "Nothing to retry");
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        *pipe = Pipeline::new(pipe.client.clone());
        job.retry();
        self.begin_job()
    }

    fn finish_job(&mut self) -> Result<()> {
        ensure!(
            matches!(
                self.view.phase,
                Phase::Finished | Phase::Stopped | Phase::Idle | Phase::Paused
            ),
            "Stop first"
        );
        self.abort_preview();
        self.store.start(|store| {
            store.finish()?;
            Ok(Saved::Cleared)
        })
    }

    pub(crate) fn cleared(&mut self) {
        self.preview_origin = None;
        self.view.resumable = false;
        self.view.images.clear();
        self.view.locked_author.clear();
        self.view.job.clear();
        self.view.generation = 0;
        self.job = None;
        self.pipeline = None;
        if !self.conflict {
            self.view.phase = Phase::Idle;
            self.status("Checkpoint cleared");
        }
    }

    fn cancel_preview(&mut self) -> Result<()> {
        if self.view.adding {
            self.dismiss_addition();
            self.status("Addition cancelled · existing tasks continue");
            return Ok(());
        }
        self.cancel_placement()
    }

    fn cancel_placement(&mut self) -> Result<()> {
        // Esc can be queued while the recovery snapshot completes.
        let recovered = self
            .job
            .as_ref()
            .is_some_and(|job| self.recovered_generation == Some(job.generation()));
        if (self.view.phase == Phase::Running && recovered)
            || (self.view.phase == Phase::Paused && self.pause_until.is_some())
        {
            return self.pause_job();
        }
        ensure!(
            matches!(self.view.phase, Phase::Ready | Phase::Preparing),
            "No open placement"
        );
        self.abort_preview();
        self.status("Placement cancelled");
        Ok(())
    }

    pub(crate) fn ensure_rate_limit(&self) -> Result<()> {
        let now = Instant::now();
        if let Some(until) = self.limited_until
            && until > now
        {
            anyhow::bail!(
                "Canvas asked us to wait {}s",
                until
                    .saturating_duration_since(now)
                    .as_secs()
                    .saturating_add(1)
            );
        }
        Ok(())
    }

    async fn join_worker(&mut self) -> Result<()> {
        ensure!(self.conflict, "No other coordinator detected");
        self.pause(Phase::Idle)?;
        drop(self.link.take());
        self.link =
            Some(cluster::start(self.local_node.clone(), false, Some(self.interface)).await?);
        self.view.coordinator = false;
        self.options.coordinator = false;
        self.view.resumable = false;
        self.view.nodes.truncate(1);
        self.view.rtt_history.clear();
        self.conflict = false;
        self.status("Waiting for coordinator");
        Ok(())
    }

    pub(crate) fn begin_job(&mut self) -> Result<()> {
        if !self.recovering {
            self.recovered_generation = None;
            self.reset_counters()?;
            if !self.view.dry_run {
                self.pipeline
                    .as_mut()
                    .context("Missing Canvas connection")?
                    .start_live_http();
            }
        }
        self.flush()?;
        let saved = self.job.as_ref().context("No job prepared")?.saved();
        self.view.job = describe(saved)?;
        self.view.saved_destination = destination(saved);
        self.view.locked_author.clone_from(&saved.author);
        self.mark_running();
        self.begin_sync();
        Ok(())
    }

    fn mark_running(&mut self) {
        self.view.phase = Phase::Running;
        self.view.resumable = true;
        self.view.yes = false;
        self.view.preview = None;
        self.view.synced = false;
        let start = Instant::now();
        self.dips.begin(start);
        let elapsed = Duration::try_from_secs_f64(self.view.elapsed).unwrap_or_default();
        self.active_since = Some(start.checked_sub(elapsed).unwrap_or(start));
        self.status(if self.view.dry_run {
            "Simulation running · no public writes"
        } else {
            "Job running"
        });
    }

    fn reset_counters(&mut self) -> Result<()> {
        self.metrics = Metrics::new()?;
        self.reset_diagnostics();
        self.view.http = model::HttpStats::default();
        self.view.requests_ps = 0.0;
        self.view.elapsed = 0.0;
        self.view.rtt_ms = [0.0; 3];
        self.view.accepted_history.clear();
        self.view.accepted_ps = 0.0;
        self.view.errors = 0;
        self.view.conflicts = 0;
        self.view.refreshes = 0;
        self.view.sync_detail.clear();
        self.view.deferred = 0;
        self.view.reconnects = 0;
        self.invalid = 0;
        self.retries = 0;
        self.pause_until = None;
        Ok(())
    }

    pub(crate) fn pause(&mut self, phase: Phase) -> Result<()> {
        self.edit = None;
        self.cancel_publications();
        self.cancel_leases();
        self.recovered_generation = None;
        self.abort_preview();
        self.view.phase = phase;
        if let Some(since) = self.active_since.take() {
            self.view.elapsed = since.elapsed().as_secs_f64();
        }
        if let Some(job) = &self.job {
            job.report(&mut self.view);
        }
        self.flush()?;
        if !self.drain_writes() {
            self.pipeline = None;
            self.job = None;
        }
        self.view.resumable &= self.view.coordinator;
        Ok(())
    }
}
