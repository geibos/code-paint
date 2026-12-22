use super::{acknowledge, live_pair, pending_pair, start_quote, submission};
use crate::paint::{Feed, Pipeline, Receipt, Runtime, Timed, WindowLimits, recovery::Interruption};
use anyhow::{Context as _, Result, ensure};
use canvas::{Client, Reply, Update};
use core::future::ready;
use engine::Operation;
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
    app.pipeline.as_mut().context("active")?.client =
        Client::local(&address, model::HttpMode::Auto)?;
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

fn unpriced(app: &mut Runtime) -> Result<model::PaintLanes> {
    app.job.as_ref().context("job")?.report(&mut app.view);
    app.pipeline
        .as_ref()
        .context("pipeline")?
        .report_retries(&mut app.view);
    Ok(app.view.unpriced)
}

#[tokio::test]
async fn repeated_rotations_keep_limits_across_automatic_recovery() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    app.view.dry_run = false;
    app.start_live_http()?;
    let before = limits(&app)?;
    app.interrupted(Operation::Pricing, 0, Interruption::Rotation)?;
    ensure!(unpriced(&mut app)?.initial == 1, "lost delayed GET");
    retry(&mut app)?;
    ensure!(unpriced(&mut app)?.initial == 0, "duplicate delayed GET");
    app.interrupted(Operation::Pricing, 0, Interruption::Rotation)?;
    ensure!(app.view.phase == Phase::Paused, "unbounded GET retries");
    app.pipeline = Some(Pipeline::new(Client::dry()));
    app.recovering = true;
    app.start_live_http()?;
    ensure!(limits(&app)? == before, "rotation reset the limits");
    Ok(())
}

fn limits(app: &Runtime) -> Result<WindowLimits> {
    let http = super::http::slots(app)?;
    Ok((http.pricing.slots.limit, http.publish.slots.limit))
}

#[tokio::test]
async fn normal_rotation_retries_get_but_quarantines_post_without_shrinking() -> Result<()> {
    let (mut app, _sender) = live_pair()?;
    app.view.dry_run = false;
    app.start_live_http()?;
    let before = limits(&app)?;
    app.job
        .as_mut()
        .context("job")?
        .transition(1, Mark::Pending);
    app.interrupted(Operation::Pricing, 0, Interruption::Rotation)?;
    app.interrupted(Operation::Publish, 1, Interruption::Rotation)?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    ensure!(
        pipe.feed.unknown() == 1 && pipe.writes.is_empty(),
        "POST needs a snapshot"
    );
    pipe.feed.invalidate();
    app.synchronize()?;
    ensure!(limits(&app)? == before, "GOAWAY changed admission limits");
    retry(&mut app)
}

#[tokio::test]
async fn lost_posts_only_cut_their_own_window_once_and_log_the_reason() -> Result<()> {
    let mut app = pending_pair()?;
    app.view.dry_run = false;
    app.start_live_http()?;
    for index in 0..2 {
        let error = io::Error::from(io::ErrorKind::ConnectionReset);
        let call = Timed::measure(Instant::now(), ready(Err(error.into()))).await;
        app.record_receipt(Receipt::Sent(submission(&app, index)?, call))?;
    }
    let pipe = app.pipeline.as_mut().context("active")?;
    pipe.window.suspend().record(&mut app, "GET price");
    check_fault_log(&app)
}

fn check_fault_log(app: &Runtime) -> Result<()> {
    let mut changes = app
        .view
        .logs
        .iter()
        .filter(|line| line.contains("slots ") && line.contains('→'));
    let event = changes.next().context("missing change")?;
    ensure!(
        event.contains("POST slots 256→128 · transport · reset"),
        "wrong change"
    );
    ensure!(changes.next().is_none(), "duplicate or GET penalty");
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
