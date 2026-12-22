use crate::{
    author,
    control::{describe, destination},
    paint::{Pipeline, Saved},
    runtime::Runtime,
};
use anyhow::{Context as _, Error, Result, ensure};
use canvas::{Client, Config};
use engine::Job;
use model::{Board, Candidate, ImageStatus, PaintMode, Phase, Pixel, Preview, Request};
use std::{
    mem,
    sync::{Arc, Mutex, MutexGuard},
};
use storage::{Checkpoint, Mark};
use tokio::task;

mod collection;
pub(crate) use collection::{Edit, Edited};

pub(crate) type SavedJob = (Checkpoint, Vec<Mark>);
pub(crate) type Launch = (Job, Client);
type Position = (u16, u16);
type Size = (u32, u32);

struct Selection {
    index: usize,
    confirmed: bool,
    replace: bool,
}

pub(crate) struct Prepared {
    client: Client,
    mode: PaintMode,
    review: Vec<ImageStatus>,
    config: Config,
    board: Board,
    preview: Arc<Preview>,
    targets: Vec<Vec<Pixel>>,
    resume: Option<SavedJob>,
}

const DRY: &str = "Offline simulation";

// Dropping the pending task cannot stop an image decoder already on a blocking thread.
static RENDER: Mutex<()> = Mutex::new(());

fn render_guard() -> Result<MutexGuard<'static, ()>> {
    RENDER
        .try_lock()
        .map_err(|error| Error::msg(format!("Cannot prepare another placement: {error}")))
}

fn placement(saved: &Checkpoint, board: &Board) -> Result<Position> {
    let (left, top) = saved
        .request
        .position
        .context("Missing selected position")?;
    let (width, height) = saved.size;
    // The last cell covers the entire row-major rectangle, including transparent margins.
    let last =
        |start: u16, length: u32| start.checked_add(u16::try_from(length.checked_sub(1)?).ok()?);
    let corner = last(left, width).zip(last(top, height));
    ensure!(
        corner
            .and_then(|(right, bottom)| board.index(right, bottom))
            .is_some(),
        "Saved placement no longer fits"
    );
    Ok((left, top))
}

fn validate_target(pixel: Pixel, (left, top): Position, (width, height): Size) -> Result<()> {
    let col = u32::from(
        pixel
            .x
            .checked_sub(left)
            .context("Invalid checkpoint column")?,
    );
    let row = u32::from(pixel.y.checked_sub(top).context("Invalid checkpoint row")?);
    ensure!(
        col < width && row < height,
        "Checkpoint pixel out of bounds"
    );
    Ok(())
}

fn tally_target(board: &Board, pixel: Pixel, candidate: &mut Candidate) -> Result<()> {
    let index = board
        .index(pixel.x, pixel.y)
        .context("Missing checkpoint pixel")?;
    let current = *board.rgb.get(index).context("Missing background")?;
    if current == pixel.rgb {
        candidate.matched = candidate.matched.saturating_add(1);
    } else {
        let heat = board
            .heat
            .as_ref()
            .and_then(|map| map.get(index))
            .copied()
            .unwrap_or_default();
        candidate.cost += 2.0_f64.powi(i32::from(heat));
    }
    Ok(())
}

fn restore_candidate(saved: &Checkpoint, board: &Board) -> Result<Candidate> {
    let origin = placement(saved, board)?;
    let mut candidate = Candidate {
        x: origin.0,
        y: origin.1,
        total: saved.pixels.len(),
        ..Candidate::default()
    };
    for &pixel in &saved.pixels {
        if saved.images.is_empty() {
            validate_target(pixel, origin, saved.size)?;
        }
        tally_target(board, pixel, &mut candidate)?;
    }
    Ok(candidate)
}

fn placement_problem(error: &Error) -> String {
    canvas::http_status(error).map_or_else(
        || format!("{error:#}"),
        |code| format!("Canvas HTTP {code}"),
    )
}

fn restore_preview(saved: &Checkpoint, board: &Board) -> Result<Preview> {
    let candidate = restore_candidate(saved, board)?;
    let (width, height) = saved.size;
    Ok(Preview {
        request: saved.request.clone(),
        width,
        height,
        heat_known: board.heat.is_some(),
        candidates: vec![candidate],
    })
}

fn simulate(board: &mut Board, saved: &Checkpoint, marks: &[Mark]) -> Result<()> {
    for (pixel, mark) in saved.pixels.iter().zip(marks) {
        if matches!(mark, Mark::Matched | Mark::Accepted) {
            let index = board
                .index(pixel.x, pixel.y)
                .context("Invalid saved pixel")?;
            *board
                .rgb
                .get_mut(index)
                .context("Missing simulation pixel")? = pixel.rgb;
        }
    }
    Ok(())
}

impl Prepared {
    pub(crate) const fn saved(&self) -> Option<&SavedJob> {
        self.resume.as_ref()
    }
    fn restored(
        client: Client,
        config: Config,
        mut board: Board,
        (saved, marks): SavedJob,
    ) -> Result<Self> {
        ensure!(
            saved.board_size == (board.width, board.height) && saved.ends_at == config.ends_at,
            "Canvas event changed · prepare a new placement"
        );
        if saved.request.dry_run {
            simulate(&mut board, &saved, &marks)?;
        }
        Self::on_board(client, config, board, (saved, marks))
    }

    fn on_board(
        client: Client,
        config: Config,
        board: Board,
        (saved, marks): SavedJob,
    ) -> Result<Self> {
        ensure!(
            saved.board_size == (board.width, board.height) && saved.ends_at == config.ends_at,
            "Canvas event changed · prepare a new placement"
        );
        let preview = Arc::new(restore_preview(&saved, &board)?);
        let review = Job::preview(&saved, &marks, &board);
        Ok(Self {
            client,
            mode: saved
                .images
                .first()
                .map_or(PaintMode::Once, |layer| layer.mode),
            review,
            config,
            board,
            preview,
            targets: Vec::new(),
            resume: Some((saved, marks)),
        })
    }

    async fn refresh(client: Client, saved: SavedJob) -> Result<Self> {
        let (config, board) = client.snapshot().await?;
        task::spawn_blocking(move || Self::on_board(client, config, board, saved)).await?
    }

    fn checkpoint(&mut self, index: usize, name: &str, endpoint: String) -> Result<Checkpoint> {
        let selected = self
            .preview
            .candidates
            .get(index)
            .context("Invalid placement")?;
        let pixels = self.targets.get_mut(index).context("Missing target")?;
        let mut request = self.preview.request.clone();
        request.position = Some((selected.x, selected.y));
        let simulation = request.dry_run && name.is_empty();
        let artist = if simulation { "simulation" } else { name };
        Ok(Checkpoint {
            endpoint,
            ends_at: mem::take(&mut self.config.ends_at),
            board_size: (self.board.width, self.board.height),
            size: (self.preview.width, self.preview.height),
            request,
            author: author(artist).map_err(Error::msg)?,
            pixels: mem::take(pixels),
            images: Vec::new(),
        })
    }

    fn into_job(mut self, index: usize, name: &str, endpoint: String) -> Result<Launch> {
        let (saved, marks) = if let Some(recovered) = self.resume.take() {
            recovered
        } else {
            let mut saved = self.checkpoint(index, name, endpoint)?;
            saved.start_image(self.mode);
            let marks = vec![Mark::Open; saved.pixels.len()];
            (saved, marks)
        };
        Ok((Job::restore(saved, marks, &self.board)?, self.client))
    }

    async fn resume(client: Client, checkpoint: SavedJob) -> Result<Self> {
        let (config, board) = client.snapshot().await?;
        let prepared =
            task::spawn_blocking(move || Self::restored(client, config, board, checkpoint))
                .await??;
        if prepared.preview.request.dry_run {
            prepared.client.restore_dry(&prepared.board).await?;
        }
        Ok(prepared)
    }

    async fn plan(client: Client, request: Request, mode: PaintMode) -> Result<Self> {
        let (config, board) = client.snapshot().await?;
        task::spawn_blocking(move || {
            let _render = render_guard()?;
            let (preview, targets) = paint_image::plan(&request, &board)?;
            Ok(Self {
                client,
                mode,
                review: Vec::new(),
                config,
                board,
                preview: Arc::new(preview),
                targets,
                resume: None,
            })
        })
        .await?
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Runtime preview lifecycle is isolated from operator commands"
)]
impl Runtime {
    fn client(&self, request: &Request) -> Result<Client> {
        if request.dry_run {
            return Ok(Client::dry());
        }
        ensure!(!self.view.dry_only, "Offline mode cannot open Canvas");
        self.ensure_rate_limit()?;
        self.options.local.as_deref().map_or_else(
            || Client::live(self.options.http_version),
            |base| Client::local(base, self.options.http_version),
        )
    }

    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "The existing Runtime endpoint contract takes the request dry_run flag"
    )]
    pub(crate) fn endpoint(&self, dry: bool) -> String {
        if dry {
            DRY.to_owned()
        } else {
            self.options
                .local
                .clone()
                .unwrap_or_else(|| "https://canvas.bandwidthyt.com".to_owned())
        }
    }

    fn prepare_mode(&mut self, mut request: Request, mode: PaintMode) -> Result<()> {
        ensure!(
            self.view.coordinator
                && !self.conflict
                && !matches!(
                    self.view.phase,
                    Phase::Running | Phase::Calibrating | Phase::Preparing | Phase::Conflict
                ),
            "Stop the current operation first"
        );
        request.dry_run |= self.view.dry_only;
        let client = self.client(&request)?;
        self.recovering = false;
        self.begin_prepare(&request);
        let _task = self.pending.spawn(Prepared::plan(client, request, mode));
        Ok(())
    }

    fn begin_prepare(&mut self, request: &Request) {
        let dry = request.dry_run;
        self.view.preview_id = self.view.preview_id.wrapping_add(1);
        if self.preview_origin.is_some() || dry {
            self.view.yes = false;
        }
        if self.preview_origin.is_none() {
            self.preview_origin = Some((self.view.phase, self.view.dry_run));
        }
        self.pause_until = None;
        self.prepared = None;
        self.view.preview = None;
        self.view.synced = false;
        self.view.dry_run = dry;
        self.view.endpoint = self.endpoint(dry);
        self.view.phase = Phase::Preparing;
        self.status("Loading board and image");
    }

    pub(crate) fn abort_preview(&mut self) {
        self.dismiss_addition();
        self.recovering = false;
        self.pause_until = None;
        self.view.yes = false;
        self.view.synced = false;
        if let Some((phase, dry)) = self.preview_origin.take() {
            self.view.phase = phase;
            self.view.dry_run = dry;
            self.view.endpoint = self.endpoint(dry);
        }
    }

    pub(crate) fn prepare_saved(&mut self) -> Result<()> {
        ensure!(
            self.view.coordinator
                && !self.conflict
                && matches!(
                    self.view.phase,
                    Phase::Stopped | Phase::Idle | Phase::Paused
                ),
            "Cannot resume in this state"
        );
        self.view.yes = false;
        ensure!(self.view.resumable, "No saved job");
        self.store.start(|store| {
            let checkpoint = store.load()?.context("No saved job")?;
            Ok(Saved::Loaded(Box::new(checkpoint)))
        })?;
        self.preview_origin = Some((self.view.phase, self.view.dry_run));
        self.view.phase = Phase::Preparing;
        self.status("Opening saved job");
        Ok(())
    }

    pub(crate) fn loaded(&mut self, checkpoint: SavedJob) -> Result<()> {
        if self.view.phase != Phase::Preparing || self.blocked() {
            return Ok(());
        }
        let client = match self.saved_client(&checkpoint.0) {
            Ok(client) => client,
            Err(error) => {
                if self.recovering {
                    self.pause(Phase::Stopped)?;
                } else {
                    self.abort_preview();
                }
                self.status(format!("Cannot resume: {error:#}"));
                return Ok(());
            }
        };
        self.begin_prepare(&checkpoint.0.request);
        let _task = self.pending.spawn(Prepared::resume(client, checkpoint));
        Ok(())
    }

    fn saved_client(&self, saved: &Checkpoint) -> Result<Client> {
        let dry = saved.request.dry_run;
        ensure!(
            saved.endpoint == self.endpoint(dry),
            "Different endpoint · prepare a new placement"
        );
        ensure!(
            dry || author(&saved.author).is_ok_and(|valid| valid == saved.author),
            "Invalid saved author"
        );
        self.client(&saved.request)
    }

    pub(crate) fn preparation_done(&mut self, prepared: Result<Prepared>) -> Result<()> {
        if self.view.adding && self.view.phase == Phase::Running {
            return self.addition_ready(prepared);
        }
        if self.view.phase != Phase::Preparing {
            return self.cancelled_proposal(prepared.as_ref().err());
        }
        let next = match prepared {
            Ok(next) => next,
            Err(error) => return self.preview_error(&error),
        };
        self.show_prepared(next)
    }

    fn cancelled_proposal(&mut self, failure: Option<&Error>) -> Result<()> {
        if let Some(wait) = failure.and_then(canvas::retry_after) {
            return self.backoff("Canvas HTTP 429 · rate limit", Some(wait));
        }
        if failure.is_some_and(canvas::forbidden) {
            return self.stop_canvas("Canvas HTTP 403");
        }
        Ok(())
    }

    fn preview_error(&mut self, error: &Error) -> Result<()> {
        if self.recovering && canvas::forbidden(error) {
            self.pause(Phase::Stopped)?;
            self.status("Canvas access denied · recovery stopped: HTTP 403");
            return Ok(());
        }
        let delay = canvas::retry_after(error);
        if self.recovering {
            return self.backoff(&placement_problem(error), delay);
        }
        self.abort_preview();
        if let Some(wait) = delay {
            self.limit(wait);
        }
        self.status(format!("Placement failed: {}", placement_problem(error)));
        Ok(())
    }

    fn show_prepared(&mut self, next: Prepared) -> Result<()> {
        if self.recovering && (next.resume.is_none() || next.config.read_only) {
            self.pause(Phase::Stopped)?;
            self.status("Cannot recover this job · review placement");
            return Ok(());
        }
        self.show_preview(&next);
        self.view.preview_modes = if next.review.is_empty() {
            vec![next.mode]
        } else {
            next.review.iter().map(|image| image.mode).collect()
        };
        self.view.images.clone_from(&next.review);
        self.prepared = Some(next);
        if self.recovering {
            let recovery = self.start(0, true, false);
            self.recovering = false;
            recovery?;
        }
        Ok(())
    }

    fn show_preview(&mut self, next: &Prepared) {
        self.view.phase = Phase::Ready;
        self.view.width = next.board.width;
        self.view.height = next.board.height;
        self.view.bits = next.config.base_bits;
        self.view.kib = next.config.pow_kib;
        self.view.synced = true;
        self.view.preview = Some(Arc::clone(&next.preview));
        if let Some((saved, _)) = &next.resume {
            self.view.locked_author.clone_from(&saved.author);
            self.status(format!(
                "Resume: review placement · author {}",
                saved.author
            ));
        } else if next.config.read_only {
            self.status("Board is closed · review only");
        } else {
            self.status("Select a placement");
        }
    }

    fn authorize(&self, choice: &Selection) -> Result<()> {
        ensure!(
            self.view.coordinator && self.view.phase == Phase::Ready && !self.conflict,
            "Prepare a placement first"
        );
        let ready = self.prepared.as_ref().context("Missing placement")?;
        ensure!(
            ready.resume.is_some() || !self.store.busy(),
            "Waiting for local journal"
        );
        let dry = ready.preview.request.dry_run;
        ensure!(!ready.config.read_only, "Canvas is closed");
        if !dry {
            self.ensure_rate_limit()?;
        }
        self.confirm(ready, choice)
    }

    fn confirm(&self, ready: &Prepared, choice: &Selection) -> Result<()> {
        let dry = ready.preview.request.dry_run;
        let resume = ready.resume.is_some();
        ensure!(
            choice.confirmed || (!resume && (dry || self.view.yes)),
            "Confirm this placement first"
        );
        ensure!(
            dry || resume || !self.view.author.is_empty(),
            "Set an artist name first"
        );
        ensure!(
            resume || !self.view.resumable || choice.replace,
            "Confirm replacement of the saved job"
        );
        ensure!(
            choice.index < ready.preview.candidates.len(),
            "Invalid placement"
        );
        Ok(())
    }

    fn commit_selection(&mut self, choice: &Selection) -> Result<()> {
        let next = self.prepared.take().context("Missing prepared job")?;
        let endpoint = self.endpoint(next.preview.request.dry_run);
        let index = choice.index;
        if next.resume.is_some() {
            let launch = next.into_job(index, &self.view.author, endpoint)?;
            return self.install_job(launch);
        }
        let artist = self.view.author.clone();
        let replace = choice.replace;
        self.store.start(move |store| {
            let launch = next.into_job(index, &artist, endpoint)?;
            store.replace(launch.0.saved(), replace)?;
            Ok(Saved::Replaced(Box::new(launch)))
        })?;
        self.view.phase = Phase::Preparing;
        self.view.preview = None;
        self.status("Saving placement");
        Ok(())
    }

    pub(crate) fn replaced(&mut self, launch: Launch) -> Result<()> {
        if self.view.phase == Phase::Preparing && !self.blocked() {
            return self.install_job(launch);
        }
        // Stop/Esc can win the race with committing an authorized replacement.
        // Retain the new checkpoint, but never start it on a late acknowledgement.
        self.preview_origin = None;
        self.job = None;
        self.pipeline = None;
        self.view.resumable = true;
        self.view.job = describe(launch.0.saved())?;
        self.view.saved_destination = destination(launch.0.saved());
        launch.0.report(&mut self.view);
        if !self.conflict {
            self.view.phase = Phase::Stopped;
            self.status("Placement saved · resume to start");
        }
        Ok(())
    }

    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "Action::Start carries separate placement and replacement confirmations"
    )]
    pub(crate) fn start(&mut self, index: usize, confirmed: bool, replace: bool) -> Result<()> {
        let choice = Selection {
            index,
            confirmed,
            replace,
        };
        // The first explicit Start consumes --yes even if the placement is rejected.
        let authorization = self.authorize(&choice);
        self.view.yes = false;
        authorization?;
        self.commit_selection(&choice)
            .inspect_err(|_| self.abort_preview())
    }

    fn install_job(&mut self, (mut job, client): Launch) -> Result<()> {
        if self.recovering
            && let Some(counts) = self.view.pass_paints
        {
            job.continue_pass(counts);
        }
        self.recovered_generation = self.recovering.then(|| job.generation());
        self.preview_origin = None;
        self.view.preview = None;
        self.view.preview_modes.clear();
        self.view.adding = false;
        self.view.phase = Phase::Stopped;
        self.view.resumable = true;
        self.job = Some(job);
        self.pipeline = Some(Pipeline::new(client));
        self.begin_job()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Board, Checkpoint, Client, Mark, Pixel, Prepared, Request, Runtime, restore_preview,
    };
    use anyhow::{Context as _, Result, ensure};
    use image::{Rgba, RgbaImage};
    use model::{Action, Order, Phase};
    use std::path::Path;
    use storage::Store;

    async fn finish_resume(app: &mut Runtime) -> Result<()> {
        let loaded = app.store.next().await.context("read checkpoint")?;
        app.committed(loaded)?;
        let joined = app.pending.join_next().await;
        app.preparation_done(joined.context("missing preparation")??)
    }

    const BEFORE_RECONNECT: model::PaintLanes = model::PaintLanes {
        initial: 1,
        rework: 4,
    };

    async fn recovered_pass() -> Result<Runtime> {
        let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
        let (config, board) = Client::dry().snapshot().await?;
        let mut saved = frozen_job();
        saved.request.dry_run = true;
        saved.endpoint = app.endpoint(true);
        saved.author = "Original".into();
        saved.ends_at = config.ends_at;
        saved.board_size = (board.width, board.height);
        app.store.idle()?.replace(&saved, false)?;
        app.store.idle()?.record(&[(0, Mark::Accepted)])?;
        app.view.pass_paints = Some(BEFORE_RECONNECT);
        app.view.phase = Phase::Paused;
        app.view.resumable = true;
        app.recovering = true;
        app.prepare_saved()?;
        finish_resume(&mut app).await?;
        Ok(app)
    }

    async fn dry_placement() -> Result<Prepared> {
        let client = Client::dry();
        let (config, board) = client.snapshot().await?;
        let mut target = frozen_job();
        target.request.dry_run = true;
        let preview = restore_preview(&target, &board)?.into();
        Ok(Prepared {
            client,
            mode: model::PaintMode::Once,
            review: Vec::new(),
            config,
            board,
            preview,
            targets: vec![target.pixels],
            resume: None,
        })
    }

    #[tokio::test]
    async fn stop_while_saving_never_auto_starts_an_authorized_dry_placement() -> Result<()> {
        let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
        app.view.phase = Phase::Preparing;
        app.preparation_done(Ok(dry_placement().await?))?;
        app.start(0, true, false)?;
        app.action(Action::Stop).await?;
        let saved = app.store.next().await.context("checkpoint write")?;
        app.committed(saved)?;
        ensure!(app.view.phase == Phase::Stopped, "late start after Stop");
        ensure!(app.pipeline.is_none(), "late subscription after Stop");
        let (checkpoint, _) = app.store.idle()?.load()?.context("saved placement")?;
        ensure!(checkpoint.request.dry_run, "saved a public target");
        ensure!(app.view.resumable, "checkpoint not offered for review");
        Ok(())
    }

    #[tokio::test]
    async fn late_escape_pauses_recovered_pass_and_preserves_dry_receipts() -> Result<()> {
        let mut app = recovered_pass().await?;
        ensure!(app.view.phase == Phase::Running, "not recovered");
        let job = app.job.as_ref().context("missing job")?;
        ensure!(job.saved().author == "Original", "recovery changed author");
        let target = job.pixel(0).context("missing target")?;
        let pipe = app.pipeline.as_ref().context("missing pipeline")?;
        let (_, fresh) = pipe.client.snapshot().await?;
        ensure!(fresh.matches(target), "refresh lost an accepted pixel");
        app.action(Action::CancelPreview).await?;
        ensure!(app.view.phase == Phase::Paused, "late Esc lost");
        ensure!(
            app.pause_until.is_none(),
            "cancel must not schedule retries"
        );
        app.shutdown_writes().await?;
        ensure!(
            app.store.idle()?.unfinished()?,
            "cancel dropped the checkpoint"
        );
        Ok(())
    }

    #[tokio::test]
    async fn recovery_keeps_pass_receipts_without_recounting_saved_marks() -> Result<()> {
        let mut app = recovered_pass().await?;
        let job = app.job.as_ref().context("recovered job")?;
        job.report(&mut app.view);
        let counts = app.view.pass_paints.context("paint counters")?;
        ensure!(
            counts.initial == 1 && counts.rework == 4,
            "recovery changed pass totals"
        );
        Ok(())
    }

    #[tokio::test]
    async fn manual_resume_requires_confirmation_and_rejects_stale_escape() -> Result<()> {
        let mut app = recovered_pass().await?;
        app.action(Action::Pause).await?;
        while let Some(done) = app.store.next().await {
            app.committed(done)?;
        }
        app.view.yes = true;
        app.action(Action::Resume).await?;
        finish_resume(&mut app).await?;
        ensure!(app.view.phase == Phase::Ready, "manual resume auto-started");
        ensure!(
            app.view.status.starts_with("Resume:") && app.view.status.contains("Original"),
            "manual review must identify the saved author and resume mode"
        );
        ensure!(app.start(0, false, false).is_err(), "resume reused --yes");
        app.start(0, true, false)?;
        let stale = app.action(Action::CancelPreview).await;
        ensure!(stale.is_err(), "old cancellation accepted for a new pass");
        ensure!(app.view.phase == Phase::Running, "new pass cancelled");
        Ok(())
    }

    fn frozen_job() -> Checkpoint {
        let first = Pixel {
            x: 2,
            y: 0,
            rgb: [0; 3],
        };
        let last = Pixel {
            x: 257,
            y: 0,
            rgb: [200; 3],
        };
        Checkpoint {
            request: Request {
                position: Some((2, 0)),
                ..Request::default()
            },
            size: (256, 1),
            pixels: vec![first, last],
            ..Checkpoint::default()
        }
    }

    #[test]
    fn rejects_target_inside_board_but_outside_saved_placement() {
        let mut saved = frozen_job();
        saved.size.0 = 255;
        let board = Board {
            width: 258,
            height: 1,
            rgb: vec![[0; 3]; 258],
            heat: None,
        };
        assert!(
            restore_preview(&saved, &board).is_err(),
            "the last pixel fits the board but not the saved placement"
        );
    }

    #[test]
    fn rejects_truncated_board_even_under_transparent_margin() {
        let mut saved = frozen_job();
        saved.pixels.truncate(1);
        let board = Board {
            width: 258,
            height: 1,
            rgb: vec![[0; 3]; 257],
            heat: None,
        };
        assert!(
            restore_preview(&saved, &board).is_err(),
            "the full saved placement must fit the snapshot"
        );
    }

    fn blend_request(dir: &Path) -> Result<Request> {
        let path = dir.join("blend.png");
        let mut image = RgbaImage::new(3, 1);
        image.put_pixel(0, 0, Rgba([200, 0, 0, 128]));
        image.put_pixel(2, 0, Rgba([0, 0, 0, 255]));
        image.save(&path)?;
        Ok(Request {
            path,
            position: Some((0, 0)),
            order: Order::Scanline,
            dry_run: true,
            ..Request::default()
        })
    }

    fn check_estimate(preview: &super::Preview, expected: (usize, usize, f64)) -> Result<()> {
        let choice = preview.candidates.first().context("missing placement")?;
        let estimate = (choice.matched, choice.total, choice.cost);
        ensure!(
            estimate == expected,
            "expected {expected:?}, got {estimate:?}"
        );
        Ok(())
    }

    fn blended_job(ends_at: String) -> Result<Checkpoint> {
        let dir = tempfile::tempdir()?;
        let request = blend_request(dir.path())?;
        let board = Board {
            width: 3,
            height: 1,
            rgb: vec![[0, 0, 255], [0; 3], [0; 3]],
            heat: Some(vec![3, 0, 0]),
        };
        let (initial, mut lists) = paint_image::plan(&request, &board)?;
        dir.close()?;
        check_estimate(&initial, (1, 2, 8.0))?;
        Ok(Checkpoint {
            request,
            board_size: (3, 1),
            size: (initial.width, initial.height),
            ends_at,
            pixels: lists.pop().context("missing targets")?,
            ..Checkpoint::default()
        })
    }

    fn check_blend(pixels: &[Pixel]) {
        let expected = [
            Pixel {
                x: 2,
                y: 0,
                rgb: [0; 3],
            },
            Pixel {
                x: 0,
                y: 0,
                rgb: [100, 0, 127],
            },
        ];
        assert_eq!(pixels, expected, "retain original order and blend");
    }

    #[tokio::test]
    async fn resume_reprices_frozen_blend_without_reordering_targets() -> Result<()> {
        let client = Client::dry();
        let (config, _) = client.snapshot().await?;
        let saved = blended_job(config.ends_at.clone())?;
        let board = Board {
            width: 3,
            height: 1,
            rgb: vec![[255; 3]; 3],
            heat: Some(vec![0, 0, 2]),
        };
        let ready = Prepared::restored(client, config, board, (saved, vec![Mark::Open; 2]))?;
        check_estimate(&ready.preview, (0, 2, 5.0))?;
        let (job, _) = ready.into_job(0, "", String::new())?;
        check_blend(&job.saved().pixels);
        Ok(())
    }
}
