use crate::{author, paint::Pipeline, runtime::Runtime};
use anyhow::{Context as _, Error, Result, ensure};
use canvas::{Client, Config};
use engine::Job;
use model::{Board, Candidate, Phase, Pixel, Preview, Request};
use std::{
    mem,
    sync::{Arc, Mutex, MutexGuard},
};
use storage::{Checkpoint, Mark};
use tokio::task::{self, JoinSet};

type SavedJob = (Checkpoint, Vec<Mark>);
type Launch = (Job, Client);
type Position = (u16, u16);
type Size = (u32, u32);

struct Selection {
    index: usize,
    confirmed: bool,
    replace: bool,
}

pub(crate) struct Prepared {
    client: Client,
    config: Config,
    board: Board,
    preview: Arc<Preview>,
    targets: Vec<Vec<Pixel>>,
    resume: Option<SavedJob>,
}

const DRY: &str = "Offline simulation";
const SIDE: u32 = 128;

// Dropping the pending task cannot stop an image decoder already on a blocking thread.
static RENDER: Mutex<()> = Mutex::new(());

fn render_guard() -> Result<MutexGuard<'static, ()>> {
    RENDER
        .try_lock()
        .map_err(|error| Error::msg(format!("Cannot start another preview: {error}")))
}

#[derive(Clone, Default)]
struct Sample {
    channels: [u64; 3],
    count: u64,
}

impl Sample {
    fn replace(&mut self, before: [u8; 3], after: [u8; 3]) {
        for ((sum, old), new) in self.channels.iter_mut().zip(before).zip(after) {
            *sum = sum
                .saturating_sub(u64::from(old))
                .saturating_add(u64::from(new));
        }
    }

    fn color(&self) -> [u8; 3] {
        self.channels.map(|sum| {
            let mean = sum
                .saturating_add(self.count >> 1)
                .div_euclid(self.count.max(1));
            u8::try_from(mean).unwrap_or(u8::MAX)
        })
    }
}

// Accumulate cells instead of allocating two full-size crops of the saved image.
struct Thumbnail {
    stride: u32,
    width: u32,
    height: u32,
    cells: Vec<Sample>,
}

impl Thumbnail {
    fn new(width: u32, height: u32) -> Result<Self> {
        let stride = width.max(height).div_ceil(SIDE);
        let cols = width.div_ceil(stride);
        let rows = height.div_ceil(stride);
        Ok(Self {
            stride,
            width: cols,
            height: rows,
            cells: vec![Sample::default(); usize::try_from(cols.saturating_mul(rows))?],
        })
    }

    fn cell(&mut self, col: u32, row: u32) -> Result<&mut Sample> {
        let index = row
            .div_euclid(self.stride)
            .saturating_mul(self.width)
            .saturating_add(col.div_euclid(self.stride));
        self.cells
            .get_mut(usize::try_from(index)?)
            .context("Invalid thumbnail offset")
    }

    fn image(&self) -> Board {
        Board {
            width: self.width,
            height: self.height,
            rgb: self.cells.iter().map(Sample::color).collect(),
            heat: None,
        }
    }

    fn fill(
        &mut self,
        board: &Board,
        (left, top): (u16, u16),
        (width, height): (u32, u32),
    ) -> Result<()> {
        for row in 0..height {
            let absolute = top
                .checked_add(u16::try_from(row)?)
                .context("Invalid row")?;
            let first = board.index(left, absolute).context("Missing row")?;
            let end = first
                .checked_add(usize::try_from(width)?)
                .context("Row overflow")?;
            let pixels = board.rgb.get(first..end).context("Missing background")?;
            for (col, color) in (0..width).zip(pixels) {
                let sample = self.cell(col, row)?;
                sample.count = sample.count.saturating_add(1);
                sample.replace([0; 3], *color);
            }
        }
        Ok(())
    }
}

fn placement(saved: &Checkpoint, board: &Board) -> Result<Position> {
    let (left, top) = saved
        .request
        .position
        .context("Missing selected position")?;
    let (width, height) = saved.size;
    ensure!(
        width > 0
            && height > 0
            && width <= board.width.saturating_sub(u32::from(left))
            && height <= board.height.saturating_sub(u32::from(top)),
        "Saved placement no longer fits"
    );
    Ok((left, top))
}

fn relative(pixel: Pixel, (left, top): Position, (width, height): Size) -> Result<Size> {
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
    Ok((col, row))
}

fn overlay(
    board: &Board,
    pixel: Pixel,
    sample: &mut Sample,
    candidate: &mut Candidate,
) -> Result<()> {
    let index = board
        .index(pixel.x, pixel.y)
        .context("Missing checkpoint pixel")?;
    let current = *board.rgb.get(index).context("Missing background")?;
    if current == pixel.rgb {
        candidate.matched = candidate.matched.saturating_add(1);
    } else {
        sample.replace(current, pixel.rgb);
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
    let (left, top) = origin;
    let mut thumbnail = Thumbnail::new(saved.size.0, saved.size.1)?;
    thumbnail.fill(board, origin, saved.size)?;
    let mut candidate = Candidate {
        x: left,
        y: top,
        total: saved.pixels.len(),
        background: thumbnail.image(),
        ..Candidate::default()
    };
    for pixel in &saved.pixels {
        let (col, row) = relative(*pixel, origin, saved.size)?;
        overlay(board, *pixel, thumbnail.cell(col, row)?, &mut candidate)?;
    }
    candidate.preview = thumbnail.image();
    Ok(candidate)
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
        let preview = Arc::new(restore_preview(&saved, &board)?);
        Ok(Self {
            client,
            config,
            board,
            preview,
            targets: Vec::new(),
            resume: Some((saved, marks)),
        })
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
        })
    }

    fn into_job(mut self, index: usize, name: &str, endpoint: String) -> Result<Launch> {
        let (saved, marks) = if let Some(recovered) = self.resume.take() {
            recovered
        } else {
            let saved = self.checkpoint(index, name, endpoint)?;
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

    async fn plan(client: Client, request: Request) -> Result<Self> {
        let (config, board) = client.snapshot().await?;
        task::spawn_blocking(move || {
            let _render = render_guard()?;
            let (preview, targets) = paint_image::plan(&request, &board)?;
            Ok(Self {
                client,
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
        self.options
            .local
            .as_deref()
            .map_or_else(Client::live, Client::local)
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

    pub(crate) fn prepare(&mut self, mut request: Request) -> Result<()> {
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
        let _task = self.pending.spawn(Prepared::plan(client, request));
        Ok(())
    }

    fn begin_prepare(&mut self, request: &Request) {
        let dry = request.dry_run;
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
        self.pending = JoinSet::new();
        self.prepared = None;
        self.recovering = false;
        self.pause_until = None;
        self.view.preview = None;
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
        let checkpoint = self.store.load()?.context("No saved job")?;
        let client = self.saved_client(&checkpoint.0)?;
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
        if self.view.phase != Phase::Preparing {
            return Ok(());
        }
        let next = match prepared {
            Ok(next) => next,
            Err(error) => return self.preview_error(&error),
        };
        self.show_prepared(next)
    }

    fn preview_error(&mut self, error: &Error) -> Result<()> {
        if self.recovering && canvas::forbidden(error) {
            self.pause(Phase::Stopped)?;
            self.status(format!(
                "Canvas access denied · recovery stopped: {error:#}"
            ));
            return Ok(());
        }
        let delay = canvas::retry_after(error);
        if self.recovering {
            return self.backoff(&error.to_string(), delay);
        }
        self.abort_preview();
        if let Some(wait) = delay {
            self.limit(wait);
        }
        self.status(format!("Preview failed: {error:#}"));
        Ok(())
    }

    fn show_prepared(&mut self, next: Prepared) -> Result<()> {
        if self.recovering && (next.resume.is_none() || next.config.read_only) {
            self.pause(Phase::Stopped)?;
            self.status("Cannot recover this job · review placement");
            return Ok(());
        }
        self.show_preview(&next);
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
            self.status(format!("Resume: review board · author {}", saved.author));
        } else if next.config.read_only {
            self.status("Board is closed · preview only");
        } else {
            self.status("Preview · select a placement");
        }
    }

    fn authorize(&self, choice: &Selection) -> Result<()> {
        ensure!(
            self.view.coordinator && self.view.phase == Phase::Ready && !self.conflict,
            "Prepare a preview first"
        );
        let ready = self.prepared.as_ref().context("Missing preview")?;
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

    fn commit_selection(&mut self, choice: &Selection) -> Result<Launch> {
        let next = self.prepared.take().context("Missing prepared job")?;
        let resume = next.resume.is_some();
        let endpoint = self.endpoint(next.preview.request.dry_run);
        let (job, client) = next.into_job(choice.index, &self.view.author, endpoint)?;
        if !resume {
            self.store.replace(job.saved(), choice.replace)?;
        }
        Ok((job, client))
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
        let launch = self
            .commit_selection(&choice)
            .inspect_err(|_| self.abort_preview())?;
        self.install_job(launch)
    }

    fn install_job(&mut self, (job, client): Launch) -> Result<()> {
        self.recovered_generation = self.recovering.then(|| job.generation());
        self.preview_origin = None;
        self.view.preview = None;
        self.view.phase = Phase::Stopped;
        self.view.resumable = true;
        self.job = Some(job);
        self.pipeline = Some(Pipeline::new(client));
        self.begin_job()
    }
}

#[cfg(test)]
mod tests {
    use super::{Board, Checkpoint, Client, Mark, Pixel, Request, Runtime, restore_preview};
    use anyhow::{Context as _, Result, ensure};
    use model::{Action, Phase};
    use std::path::Path;
    use storage::Store;

    async fn recovered_pass() -> Result<Runtime> {
        let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
        let (config, board) = Client::dry().snapshot().await?;
        let mut saved = frozen_job();
        saved.request.dry_run = true;
        saved.endpoint = app.endpoint(true);
        saved.author = "Original".into();
        saved.ends_at = config.ends_at;
        saved.board_size = (board.width, board.height);
        app.store.replace(&saved, false)?;
        app.store.record(&[(0, Mark::Accepted)])?;
        app.view.phase = Phase::Paused;
        app.view.resumable = true;
        app.recovering = true;
        app.prepare_saved()?;
        let joined = app.pending.join_next().await;
        let prepared = joined.context("missing preparation")??;
        app.preparation_done(prepared)?;
        Ok(app)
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
        ensure!(app.store.unfinished()?, "cancel dropped the checkpoint");
        Ok(())
    }

    #[tokio::test]
    async fn manual_resume_requires_confirmation_and_rejects_stale_escape() -> Result<()> {
        let mut app = recovered_pass().await?;
        app.action(Action::Pause).await?;
        app.view.yes = true;
        app.action(Action::Resume).await?;
        let joined = app.pending.join_next().await;
        app.preparation_done(joined.context("missing preview")??)?;
        ensure!(app.view.phase == Phase::Ready, "manual resume auto-started");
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
    fn invalid_target_in_partial_thumbnail_cell_is_rejected() {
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
            "the last pixel fits the board and the thumbnail but not the saved placement"
        );
    }

    #[test]
    fn frozen_preview_uses_bounded_thumbnails_and_full_resolution_counts() {
        let board = Board {
            width: 258,
            height: 1,
            rgb: vec![[0; 3]; 258],
            heat: None,
        };
        let restored = restore_preview(&frozen_job(), &board).expect("valid frozen placement");
        let choice = &restored.candidates[0];
        assert_eq!(choice.matched, 1, "count matches at original coordinates");
        assert_eq!(choice.total, 2, "transparent margin is not a target");
        assert_eq!(choice.preview.width, 128, "thumbnail width must be capped");
        let before = choice.background.rgb.last();
        let after = choice.preview.rgb.last();
        assert_eq!(before, Some(&[0; 3]), "background stays unchanged");
        assert_eq!(after, Some(&[100; 3]), "average the rightmost pair");
    }
}
