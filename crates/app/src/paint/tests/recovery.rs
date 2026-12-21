use super::{acknowledge, live_pair, pending_pair, start_quote, submission};
use crate::paint::{Feed, Pipeline, Runtime};
use anyhow::{Context as _, Result, ensure};
use canvas::{Client, Reply, Update};
use model::{Action, PaintMode, Phase, Request};
use std::{
    io,
    time::{Duration, Instant},
};
use storage::Mark;
use tokio::{net::TcpListener, sync::mpsc, time::timeout};

#[tokio::test]
async fn cancelling_a_placement_does_not_discard_server_backoff() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}", listener.local_addr()?);
    app.pipeline.as_mut().context("active")?.client = Client::local(&address)?;
    let request = Request {
        dry_run: app.view.dry_run,
        ..Request::default()
    };
    app.plan(request, PaintMode::Defend)?;
    let socket = timeout(Duration::from_secs(2), super::accept_read(listener)).await??;
    app.action(Action::CancelPreview).await?;
    super::refuse_read(socket).await?;
    let proposal = app.pending.join_next().await.context("dropped refusal")?;
    app.preparation_done(proposal?)?;
    ensure!(app.ensure_rate_limit().is_err(), "lost 429");
    ensure!(app.view.phase == Phase::Paused, "publishing despite 429");
    Ok(())
}

#[tokio::test]
async fn interrupted_price_stays_local_and_respects_the_admission_window() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    drop(start_quote(&mut app).await?);
    let ready = timeout(
        Duration::from_secs(3),
        Pipeline::next(app.pipeline.as_mut()),
    )
    .await??;
    app.progress(ready)?;
    ensure!(
        app.view.phase == Phase::Running && app.pause_until.is_none(),
        "GET stopped the pass: {}",
        app.view.status
    );
    retry(&mut app)
}

fn retry(app: &mut Runtime) -> Result<()> {
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.client = Client::dry();
    let job = app.job.as_mut().context("job")?;
    let later = Instant::now()
        .checked_add(Duration::from_secs(1))
        .context("time")?;
    ensure!(pipe.retry_price(job, None, later), "lost GET");
    ensure!(pipe.pricing == 1, "expected one retried GET");
    ensure!(!pipe.retry_price(job, None, later), "duplicate retry");
    Ok(())
}

#[tokio::test]
async fn ambiguous_post_never_replays_before_a_snapshot() -> Result<()> {
    let mut app = pending_pair()?;
    let (sender, receiver) = mpsc::channel(8);
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed = Feed::new(receiver);
    let failure = io::Error::from(io::ErrorKind::ConnectionReset);
    app.receipt(submission(&app, 0)?, Err(failure.into()))?;
    ensure!(
        app.view.phase == Phase::Running,
        "POST stopped unrelated work"
    );
    let (_, marks) = app.store.idle()?.load()?.context("saved")?;
    ensure!(
        marks == [Mark::Pending; 2],
        "lost the unknown durable outcome"
    );
    merge(&mut app, &sender).await
}

async fn merge(app: &mut Runtime, sender: &mpsc::Sender<Update>) -> Result<()> {
    let job = app.job.as_ref().context("job")?;
    sender.try_send(Update::Pixel(job.pixel(0).context("target")?))?;
    let pipe = app.pipeline.as_mut().context("pipe")?;
    pipe.feed.install(super::matching_first());
    app.synchronize()?;
    app.flush()?;
    acknowledge(app).await?;
    let (_, after) = app.store.idle()?.load()?.context("snapshot")?;
    ensure!(
        after == [Mark::Matched, Mark::Pending],
        "do not charge another POST"
    );
    Ok(())
}

#[tokio::test]
async fn an_unknown_post_does_not_drain_other_inflight_writes() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    let job = app.job.as_mut().context("job")?;
    job.transition(0, Mark::Pending);
    job.transition(1, Mark::Pending);
    let lost = io::Error::from(io::ErrorKind::ConnectionReset);
    app.receipt(submission(&app, 0)?, Err(lost.into()))?;
    app.pipeline.as_mut().context("pipe")?.feed.age_checks();
    app.synchronize()?;
    ensure!(
        app.view.synced && app.view.refreshes == 1,
        "other writes blocked the read"
    );
    ensure!(app.view.sync_detail.contains("uncertain"), "wrong reason");
    super::install_read(&mut app, super::matching_first())?;
    let saved = app.job.as_ref().context("job")?;
    ensure!(
        saved.pending() == 1 && saved.on_board() == 1,
        "do not retire the other write"
    );
    Ok(())
}

#[tokio::test]
async fn invalid_post_releases_its_observation_before_another_round() -> Result<()> {
    let mut app = pending_pair()?;
    let candidate = submission(&app, 0)?;
    let point = candidate.work.pixel;
    app.pipeline
        .as_mut()
        .context("pipeline")?
        .feed
        .submitted(point);
    app.receipt(candidate, Ok(Reply::Invalid("invalid".into())))?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    ensure!(
        !pipe.feed.take_unobserved(point),
        "old permit remained after a 400"
    );
    Ok(())
}

#[tokio::test]
async fn periodic_check_does_not_issue_more_reads_until_the_response_arrives() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    let pipeline = app.pipeline.as_mut().context("pipeline")?;
    pipeline.feed.schedule_timer();
    app.synchronize()?;
    let reads = app.view.refreshes;
    for _ in 0..10 {
        app.synchronize()?;
    }
    ensure!(
        reads == 1 && app.view.refreshes == reads,
        "parallel snapshot reads"
    );
    Ok(())
}
