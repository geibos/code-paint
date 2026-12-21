use super::{Runtime, install_read, live_pair, matching_first, reject};
use crate::paint::Action;
use anyhow::{Context as _, Result, ensure};
use canvas::Update;
use engine::Operation;
use model::Phase;
use std::{io, time::Instant};

fn occurrences(app: &Runtime, text: &str) -> usize {
    app.view
        .logs
        .iter()
        .filter(|line| line.contains(text))
        .count()
}

#[tokio::test]
async fn one_interval_per_read_even_when_polling_repeatedly() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    app.dips.begin(Instant::now());
    reject(&mut app, 0)?;
    reject(&mut app, 1)?;
    for _ in 0..4 {
        app.synchronize()?;
    }
    ensure!(
        occurrences(&app, "s Sync start · background") == 1,
        "timed start"
    );
    ensure!(occurrences(&app, "409=2") == 1, "missing check count");
    install_read(&mut app, matching_first())?;
    app.synchronize()?;
    ensure!(occurrences(&app, "Sync done") == 1, "one completion");
    ensure!(
        occurrences(&app, "ms · background") == 1,
        "missing elapsed time"
    );
    Ok(())
}

#[tokio::test]
async fn reload_replaces_a_background_interval_and_pause_ends_it_once() -> Result<()> {
    let (mut app, sender) = live_pair()?;
    app.pipeline.as_mut().context("feed")?.feed.schedule_timer();
    app.synchronize()?;
    sender.try_send(Update::Reload)?;
    app.synchronize()?;
    ensure!(
        occurrences(&app, "Sync superseded") == 1,
        "old timer must not look successful"
    );
    ensure!(
        occurrences(&app, "Sync start · barrier · WS reload") == 1,
        "missing barrier"
    );
    app.pause(Phase::Paused)?;
    app.cancel_publications();
    ensure!(
        occurrences(&app, "Sync cancelled") == 1,
        "duplicate cancellation"
    );
    Ok(())
}

#[tokio::test]
async fn a_ws_backlog_has_its_own_interval_inside_a_background_read() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    app.pipeline.as_mut().context("feed")?.feed.schedule_timer();
    app.synchronize()?;
    app.trace_sync(Action::Wait);
    app.trace_sync(Action::Wait);
    app.trace_sync(Action::Ready);
    install_read(&mut app, matching_first())?;
    ensure!(occurrences(&app, "WS backlog") == 2, "nested start and end");
    ensure!(occurrences(&app, "periodic") == 2, "timer not superseded");
    ensure!(
        occurrences(&app, "superseded") == 0,
        "no false cancellation"
    );
    Ok(())
}

#[tokio::test]
async fn final_transaction_cannot_launch_a_reload() -> Result<()> {
    let (mut app, sender) = live_pair()?;
    app.pipeline.as_mut().context("feed")?.finishing = true;
    sender.try_send(Update::Reload)?;
    app.tick()?;
    ensure!(
        app.view.refreshes == 0,
        "stale refresh would outlive the pass"
    );
    ensure!(occurrences(&app, "Sync start") == 0, "orphan span");
    Ok(())
}

#[tokio::test]
async fn transient_selective_read_error_does_not_release_or_pause() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    reject(&mut app, 0)?;
    reject(&mut app, 1)?;
    app.synchronize()?;
    let reset = io::Error::from(io::ErrorKind::ConnectionReset);
    app.request_failed(Operation::Board, &reset.into())?;
    app.synchronize()?;
    ensure!(
        app.view.phase == Phase::Running && app.view.synced,
        "unrelated work stopped"
    );
    ensure!(
        app.view.refreshes == 1 && app.view.deferred == 2,
        "retry must back off without releasing"
    );
    ensure!(
        occurrences(&app, "Sync RGB · reset") == 1,
        "no failure detail"
    );
    Ok(())
}
