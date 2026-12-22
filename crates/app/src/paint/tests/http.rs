use super::{Pipeline, Report, Runtime, Timed, enqueue, open_pair, pending_pair};
use anyhow::{Context as _, Result, anyhow, ensure};
use canvas::{Client, Conflict, Reply};
use core::{future::ready, time::Duration};
use model::{HttpStats, Phase, RequestStats, Stage};
use std::time::Instant;
use tokio::{io::AsyncWriteExt as _, net::TcpListener, time::timeout};

const READING: Stage = Stage { used: 1, limit: 1 };

fn expect_success(stats: &RequestStats, count: u64) -> Result<()> {
    ensure!(stats.total == count, "unexpected call count");
    ensure!(stats.status.success == count, "unexpected refusal");
    Ok(())
}

pub(super) fn slots(app: &Runtime) -> Result<HttpStats> {
    let mut http = HttpStats::default();
    app.pipeline
        .as_ref()
        .context("pipeline")?
        .http_slots(&mut http);
    Ok(http)
}

async fn next_read(app: &mut Runtime) -> Result<()> {
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let report = pipe.requests.join_next().await.context("GET")??;
    app.handle_report(report)?;
    app.metrics.refresh(&mut app.view);
    Ok(())
}

pub(super) fn check_safe_log(app: &Runtime, label: &str) -> Result<()> {
    ensure!(app.view.status.contains(label), "operation missing");
    for text in &app.view.logs {
        ensure!(!text.contains("private"), "server detail leaked");
        ensure!(!text.contains("?x="), "URL query leaked");
    }
    Ok(())
}

async fn pause_after_read(app: &mut Runtime) -> Result<()> {
    // Hold the completed response in the same join set until the pause closes admission.
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let report = pipe.requests.join_next().await.context("GET")??;
    let _task = pipe.requests.spawn(ready(report));
    app.pause(Phase::Paused)
}

#[tokio::test]
async fn rate_limit_before_first_poll_releases_price_and_config_without_a_get() -> Result<()> {
    let mut app = pending_pair()?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.schedule_quote(app.job.as_ref().context("job")?, 0, None);
    pipe.refresh(None);
    let sent = super::submission(&app, 1)?;
    app.receipt(sent, Ok(Reply::Limited(Duration::from_secs(60))))?;
    let pending = slots(&app)?;
    ensure!(pending.pricing.slots.used == 1, "admitted price");
    ensure!(pending.config.slots == READING, "admitted config");
    next_read(&mut app).await?;
    next_read(&mut app).await?;
    let done = slots(&app)?;
    ensure!(done.pricing.slots.used == 0, "release price");
    ensure!(done.config.slots.used == 0, "release config");
    ensure!(app.view.http.pricing.total == 0, "no price request");
    ensure!(app.view.http.config.total == 0, "no config request");
    super::acknowledge(&mut app).await?;
    ensure!(!app.drain_writes(), "drained after commit");
    Ok(())
}

#[tokio::test]
async fn detached_post_errors_never_log_server_text_or_query_strings() -> Result<()> {
    let mut app = pending_pair()?;
    app.view.phase = Phase::Stopped;
    app.detached_response(Err(anyhow!("http://private/?x=7")))?;
    app.detached_response(Ok(Reply::Closed("private event".into())))?;
    check_safe_log(&app, "POST HTTP 403")
}

#[tokio::test]
async fn late_forbidden_price_is_terminal_without_logging_the_body() -> Result<()> {
    let mut app = open_pair()?;
    let mut socket = super::start_quote(&mut app).await?;
    app.pause(Phase::Paused)?;
    let denial = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 7\r\n\r\nprivate";
    socket.write_all(denial).await?;
    let pending = Pipeline::next(app.pipeline.as_mut());
    let denied = timeout(Duration::from_secs(3), pending).await??;
    app.progress(denied)?;
    app.metrics.refresh(&mut app.view);
    ensure!(app.view.phase == Phase::Stopped, "late ban must stop");
    ensure!(app.view.http.pricing.status.forbidden == 1, "one refusal");
    check_safe_log(&app, "Price HTTP 403")
}

#[tokio::test]
async fn pricing_counts_the_base_at_receipt_even_when_paused() -> Result<()> {
    let mut app = open_pair()?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let job = app.job.as_ref().context("job")?;
    app.view.bits = pipe.client.refresh().await?.config().base_bits;
    pipe.schedule_quote(job, 0, None);
    pipe.schedule_quote(job, 1, None);
    ensure!(slots(&app)?.pricing.slots.used == 2, "admission");
    next_read(&mut app).await?;
    app.view.bits = 0;
    pause_after_read(&mut app).await?;
    ensure!(slots(&app)?.pricing.slots.used == 1, "price still draining");
    next_read(&mut app).await?;
    let http = &app.view.http;
    ensure!(slots(&app)?.pricing.slots.used == 0, "release both slots");
    ensure!(http.base_quotes == 1 && http.other_quotes == 1, "live base");
    expect_success(&http.pricing, 2)?;
    ensure!(app.view.bits == 0, "late quote cannot change config");
    Ok(())
}

#[tokio::test]
async fn late_config_is_measured_without_starting_a_board_read() -> Result<()> {
    let mut app = pending_pair()?;
    app.pipeline.as_mut().context("pipeline")?.refresh(None);
    pause_after_read(&mut app).await?;
    let reading = slots(&app)?;
    ensure!(reading.config.slots == READING, "config in flight");
    ensure!(reading.board.slots.used == 0, "no speculative RGB");
    let completion = Pipeline::next(app.pipeline.as_mut()).await?;
    app.progress(completion)?;
    app.metrics.refresh(&mut app.view);
    let http = &app.view.http;
    expect_success(&http.config, 1)?;
    ensure!(http.board.total == 0 && !app.drain_writes(), "no RGB");
    ensure!(app.view.phase == Phase::Paused, "discard late config");
    Ok(())
}

#[tokio::test]
async fn a_paused_config_refusal_counts_once_and_extends_the_deadline() -> Result<()> {
    let mut app = open_pair()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    pipe.client = Client::local(&endpoint, model::HttpMode::Auto)?;
    pipe.refresh(None);
    let limit = Duration::from_secs(3);
    let socket = timeout(limit, super::accept_read(listener)).await??;
    app.pause(Phase::Paused)?;
    timeout(limit, super::refuse_read(socket)).await??;
    let done = timeout(limit, Pipeline::next(app.pipeline.as_mut())).await??;
    app.progress(done)?;
    app.tick()?;
    app.metrics.refresh(&mut app.view);
    let config = app.view.http.config;
    ensure!(config.total == 1 && config.status.limited == 1, "one 429");
    ensure!(app.view.http.board.total == 0, "no RGB");
    ensure!(app.ensure_rate_limit().is_err(), "honor late Retry-After");
    Ok(())
}

#[tokio::test]
async fn color_reads_have_their_own_slot_and_outcome() -> Result<()> {
    let mut app = open_pair()?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let plan = pipe.client.refresh().await?;
    pipe.read_board(plan, None);
    let reading = slots(&app)?;
    ensure!(reading.config.slots.used == 0, "config done");
    ensure!(reading.board.slots == READING, "RGB in flight");
    next_read(&mut app).await?;
    ensure!(slots(&app)?.board.slots.used == 0, "release RGB");
    let http = &app.view.http;
    expect_success(&http.board, 1)?;
    ensure!(http.config.total == 0, "no scheduled config");
    Ok(())
}

#[tokio::test]
async fn undecodable_board_counts_once_without_leaking_failure_detail() -> Result<()> {
    let mut app = open_pair()?;
    let board = Timed::measure(Instant::now(), ready(Err(anyhow!("private location")))).await;
    app.handle_report(Report::Colors(Some(board)))?;
    app.metrics.refresh(&mut app.view);
    let http = &app.view.http;
    ensure!(
        http.board.total == 1 && http.board.status.failed == 1,
        "decode failure"
    );
    ensure!(
        !http.last_problem.contains("private") && !http.last_problem.is_empty(),
        "safe detail"
    );
    let lanes = &app.view.transport;
    ensure!(lanes.board.failures.get("other") == Some(&1), "RGB failure");
    ensure!(lanes.pricing.failures.is_empty(), "unrelated lane failed");
    ensure!(app.view.phase == Phase::Paused, "normal retry policy");
    check_safe_log(&app, "RGB")
}

#[tokio::test]
async fn late_conflict_keeps_only_safe_evidence_and_does_not_reprice_the_job() -> Result<()> {
    let mut app = pending_pair()?;
    app.view.bits = 3;
    let refusal = Conflict {
        bits: Some(14),
        reason: Some("duplicate proof for token=hidden 8,9".into()),
    };
    enqueue(&mut app, 0, Reply::Conflict(refusal))?;
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    app.metrics.refresh(&mut app.view);
    let http = &app.view.http;
    ensure!(http.publish.total == 1, "one POST");
    ensure!(http.publish.status.conflicts == 1, "one conflict");
    ensure!(http.conflict_bits == Some(14), "advertised price");
    ensure!(app.view.bits == 3, "not authoritative");
    let label = &http.last_problem;
    ensure!(label.contains("duplicate"), "safe category");
    ensure!(!label.contains("hidden"), "no echoed token");
    ensure!(!label.contains("8,9"), "no echoed location");
    Ok(())
}

#[tokio::test]
async fn timing_excludes_admission_and_delivery_delay_from_service() -> Result<()> {
    let admitted = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .context("admission")?;
    let mut response = Timed::measure(admitted, ready(Ok(()))).await;
    let measured = response.timing();
    ensure!(measured.start >= Duration::from_secs(1), "launch delay");
    response.completed = response
        .completed
        .checked_sub(Duration::from_secs(2))
        .context("delay")?;
    let delayed = response.timing();
    ensure!(delayed.delivery >= Duration::from_secs(2), "actor delay");
    ensure!(
        delayed.service == measured.service,
        "actor delay is not service time"
    );
    Ok(())
}
