use super::Runtime;
use crate::paint::Saved;
use anyhow::{Context as _, Result, ensure};
use image::{Rgb, RgbImage};
use model::{Action, ImageControl, ImageState, PaintMode, Phase, Request};
use std::{fs, path::Path, time::Duration};
use storage::Store;
use tokio::{
    sync::{mpsc, watch},
    time,
};

async fn until(app: &mut Runtime, ready: impl Fn(&Runtime) -> bool + Send + Sync) -> Result<()> {
    let (_tx, mut commands) = mpsc::channel(1);
    let (frames, _rx) = watch::channel(app.view.clone());
    let mut timers = (
        time::interval(Duration::from_millis(50)),
        time::interval(Duration::from_millis(15)),
    );
    time::timeout(Duration::from_secs(8), async {
        loop {
            app.publish(&frames);
            if ready(app) {
                return Ok(());
            }
            let running = app.cycle(&mut commands, &frames, &mut timers).await?;
            ensure!(running, "unexpected quit");
        }
    })
    .await
    .with_context(|| format!("timeout: {} / {:?}", app.view.status, app.view.images))?
}

async fn plan(app: &mut Runtime, folder: &Path, left: u16, mode: PaintMode) -> Result<()> {
    let path = folder.join(format!("{left}.png"));
    RgbImage::from_pixel(5, 3, Rgb([13, 37, 42])).save(&path)?;
    let request = Request {
        path,
        position: Some((left, 20)),
        dry_run: true,
        ..Request::default()
    };
    app.action(Action::Plan { request, mode }).await?;
    until(app, |runtime| runtime.view.preview.is_some()).await
}

async fn start(app: &mut Runtime) -> Result<()> {
    app.action(Action::Start {
        candidate: 0,
        confirmed: true,
        replace: false,
    })
    .await
}

fn covered(app: &Runtime, count: usize) -> bool {
    app.view.phase == Phase::Running
        && app.view.images.len() == count
        && app
            .view
            .images
            .iter()
            .all(|image| image.state == ImageState::Defending && image.matching == 15)
}

async fn pair(folder: &Path) -> Result<Runtime> {
    let mut app = Runtime::isolated(Store::open(&folder.join("state.sqlite3"))?)?;
    app.calibrate(None)?;
    until(&mut app, |state| state.view.phase == Phase::Idle).await?;
    plan(&mut app, folder, 12, PaintMode::Defend).await?;
    start(&mut app).await?;
    until(&mut app, |state| covered(state, 1)).await?;
    plan(&mut app, folder, 32, PaintMode::Defend).await?;
    ensure!(covered(&app, 1), "proposal interrupted protection");
    add_second(&mut app).await?;
    until(&mut app, |state| covered(state, 2)).await?;
    Ok(app)
}

async fn add_second(app: &mut Runtime) -> Result<()> {
    let token = app.view.preview_id;
    let stale = Action::Append {
        candidate: 0,
        preview_id: token.wrapping_sub(1),
    };
    ensure!(
        app.action(stale).await.is_err(),
        "accepted obsolete preview"
    );
    app.action(Action::Append {
        candidate: 0,
        preview_id: token,
    })
    .await
}

async fn edit(app: &mut Runtime, control: ImageControl) -> Result<()> {
    let generation = app.view.generation;
    app.action(Action::Image {
        index: 0,
        control,
        generation,
    })
    .await?;
    until(app, |state| {
        state.view.generation != generation && state.view.phase == Phase::Running
    })
    .await
}

#[tokio::test]
async fn per_image_controls_preserve_the_other_defense_and_reject_stale_indices() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut app = pair(folder.path()).await?;
    check_pause(&mut app).await?;
    edit(&mut app, ImageControl::Resume).await?;
    until(&mut app, |state| covered(state, 2)).await?;
    edit(&mut app, ImageControl::Stop).await?;
    until(&mut app, |state| covered(state, 1)).await?;
    let saved = app.job.as_ref().context("remaining job")?.saved();
    ensure!(
        saved.request.position == Some((32, 20)),
        "wrong target survived"
    );
    app.shutdown_writes().await
}

async fn check_pause(app: &mut Runtime) -> Result<()> {
    let generation = app.view.generation;
    edit(app, ImageControl::Pause).await?;
    let stale = Action::Image {
        index: 0,
        control: ImageControl::Stop,
        generation,
    };
    ensure!(
        app.action(stale).await.is_err(),
        "removed a different generation"
    );
    ensure!(
        app.view.images[0].state == ImageState::Paused,
        "first not paused"
    );
    ensure!(app.view.images[1].matching == 15, "second lost coverage");
    Ok(())
}

#[tokio::test]
async fn restart_requires_manual_resume_of_the_whole_collection_without_source_files() -> Result<()>
{
    let folder = tempfile::tempdir()?;
    Box::pin(save_pair(folder.path())).await?;
    let mut restored = Runtime::isolated(Store::open(&folder.path().join("state.sqlite3"))?)?;
    ensure!(
        restored.job.is_none() && restored.pipeline.is_none(),
        "automatic start"
    );
    restored.action(Action::Resume).await?;
    until(&mut restored, |state| state.view.phase == Phase::Ready).await?;
    ensure!(
        restored.view.images.len() == 2,
        "review must contain both images"
    );
    start(&mut restored).await?;
    until(&mut restored, |state| covered(state, 2)).await?;
    restored.shutdown_writes().await
}

#[tokio::test]
async fn escape_while_edit_is_saving_does_not_restart_the_collection() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut app = pair(folder.path()).await?;
    app.image_control(0, ImageControl::Pause, app.view.generation)?;
    until(&mut app, |state| state.view.phase == Phase::Preparing).await?;
    app.action(Action::CancelPreview).await?;
    let done = app.store.next().await.context("edit commit")?;
    app.committed(done)?;
    ensure!(app.view.phase == Phase::Stopped, "cancelled edit restarted");
    ensure!(
        app.pending.is_empty() && app.pipeline.is_none(),
        "late automatic consent"
    );
    Ok(())
}

#[tokio::test]
async fn draining_an_edit_cannot_enqueue_resume_of_an_obsolete_target() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut app = pair(folder.path()).await?;
    app.image_control(0, ImageControl::Pause, app.view.generation)?;
    if !app.store.busy() {
        app.store.start(|store| {
            store.set("author", "next")?;
            Ok(Saved::Progress)
        })?;
    }
    ensure!(
        app.operator_request(Action::Resume).await.is_err(),
        "resume bypassed edit"
    );
    ensure!(
        app.pending_resume.is_none() && app.edit.is_some(),
        "edit stranded"
    );
    Ok(())
}

async fn save_pair(folder: &Path) -> Result<()> {
    let mut app = pair(folder).await?;
    app.action(Action::Stop).await?;
    app.shutdown_writes().await?;
    drop(app);
    for name in ["12.png", "32.png"] {
        fs::remove_file(folder.join(name))?;
    }
    Ok(())
}

#[tokio::test]
async fn repair_finishes_only_after_fresh_verification() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
    app.calibrate(None)?;
    until(&mut app, |state| state.view.phase == Phase::Idle).await?;
    plan(&mut app, folder.path(), 20, PaintMode::Repair).await?;
    start(&mut app).await?;
    until(&mut app, |state| state.view.phase == Phase::Finished).await?;
    ensure!(
        app.view.on_board == 15 && app.view.refreshes >= 2,
        "no final board verification"
    );
    ensure!(
        !app.store.idle()?.unfinished()?,
        "repair kept a completed checkpoint"
    );
    Ok(())
}
