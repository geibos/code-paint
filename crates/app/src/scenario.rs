use crate::Runtime;
use anyhow::{Context as _, Result, ensure};
use image::{Rgb, RgbImage};
use model::{Action, Phase, Request, Snapshot};
use std::{fs, path::Path, time::Duration};
use storage::Store;
use tokio::{
    sync::{mpsc, watch},
    time,
};

struct Operator {
    actions: mpsc::Sender<Action>,
    screen: watch::Receiver<Snapshot>,
}

impl Operator {
    async fn wait(&mut self, phase: Phase) -> Result<Snapshot> {
        let latest = self.screen.clone();
        let state = time::timeout(
            Duration::from_secs(12),
            self.screen.wait_for(|view| view.phase == phase),
        )
        .await
        .with_context(|| {
            format!(
                "Timed out waiting for {phase:?}: {}",
                latest.borrow().status
            )
        })??;
        Ok(state.clone())
    }
    async fn start(&mut self) -> Result<()> {
        let ready = self.wait(Phase::Ready).await?;
        ensure!(
            ready.dry_run && ready.dry_only,
            "a simulated job cannot switch to the live endpoint"
        );
        self.actions
            .send(Action::Start {
                candidate: 0,
                confirmed: true,
                replace: false,
            })
            .await?;
        let _running = self.wait(Phase::Running).await?;
        Ok(())
    }
    async fn exercise(&mut self, path: &Path) -> Result<()> {
        let _idle = self.wait(Phase::Idle).await?;
        let request = Request {
            path: path.to_owned(),
            position: Some((2, 3)),
            ..Request::default()
        };
        self.actions.send(Action::Prepare(request)).await?;
        self.start().await?;
        self.pause_after_receipts(path).await
    }

    async fn pause_after_receipts(&mut self, path: &Path) -> Result<()> {
        let _progress = time::timeout(
            Duration::from_secs(8),
            self.screen.wait_for(|view| view.accepted > 0),
        )
        .await??
        .clone();
        self.actions.send(Action::Pause).await?;
        let stopped = self.wait(Phase::Paused).await?;
        ensure!(stopped.resumable, "pause lost the checkpoint");
        self.resume_without_source(path).await
    }
    async fn resume_without_source(&mut self, path: &Path) -> Result<()> {
        fs::remove_file(path)?;
        self.actions.send(Action::Resume).await?;
        self.start().await?;
        let done = self.wait(Phase::Finished).await?;
        assert_eq!(done.total, 96, "restored original dimensions without file");
        assert_eq!(done.passed, 96, "all targets visited");
        assert_eq!(
            done.on_board, 96,
            "a new subscription must retain the pixels from before the pause"
        );
        self.actions.send(Action::Quit).await?;
        Ok(())
    }
}

fn isolated_runtime(directory: &Path) -> Result<Runtime> {
    let store = Store::open(&directory.join("test.sqlite"))?;
    let mut app = Runtime::isolated(store)?;
    app.calibrate(None)?;
    Ok(app)
}

#[tokio::test]
async fn offline_pass_restores_without_the_source_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("tile.png");
    RgbImage::from_pixel(12, 8, Rgb([13, 19, 71])).save(&path)?;
    let mut app = isolated_runtime(dir.path())?;
    let (sender, receiver) = watch::channel(app.view.clone());
    let (actions, input) = mpsc::channel(4);
    let mut operator = Operator {
        actions,
        screen: receiver,
    };
    let _finished =
        tokio::try_join!(app.run(input, sender), operator.exercise(&path)).context("dry run")?;
    ensure!(
        !app.store.idle()?.unfinished()?,
        "finished jobs must not remain resumable"
    );
    Ok(())
}
