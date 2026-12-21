use super::{Feed, Gate, Pipeline, Receipt};
use crate::Runtime;
use anyhow::{Context as _, Result, ensure};
use canvas::{Client, Reply, Update};
use core::{
    future::poll_fn,
    pin::pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll, Waker},
    time::Duration,
};
use engine::{Job, Solution};
use model::{Board, Challenge, Phase, Pixel};
use std::{path::Path, sync::Arc, time::Instant};
use storage::{Checkpoint, Mark, Store};
use tokio::sync::mpsc;

fn refused_handshake(update: Update) -> Result<Runtime> {
    let mut app = pending_pair()?;
    let (sender, receiver) = mpsc::channel(1);
    sender.try_send(update)?;
    drop(sender);
    app.pipeline.as_mut().context("active pipeline")?.feed = Feed::new(receiver);
    app.tick()?;
    Ok(app)
}

#[tokio::test]
async fn closed_ws_after_forbidden_handshake_cannot_schedule_reconnect() -> Result<()> {
    let app = refused_handshake(Update::Forbidden)?;
    ensure!(
        app.view.phase == Phase::Stopped,
        "HTTP 403 must stop the pass"
    );
    ensure!(app.pause_until.is_none(), "no automatic retry after a ban");
    ensure!(
        app.view.status.contains("403"),
        "operator needs the refusal reason"
    );
    Ok(())
}

#[tokio::test]
async fn closed_ws_after_rate_limit_preserves_the_server_deadline() -> Result<()> {
    let wait = Duration::from_secs(120);
    let before = Instant::now();
    let app = refused_handshake(Update::Limited(wait))?;
    let deadline = app.limited_until.context("global sender deadline")?;
    ensure!(
        deadline.saturating_duration_since(before) >= wait,
        "full Retry-After"
    );
    ensure!(app.view.phase == Phase::Paused, "WS throttled");
    ensure!(
        app.pause_until >= Some(deadline),
        "automatic recovery respects the limit"
    );
    ensure!(
        app.ensure_rate_limit().is_err(),
        "manual resume is also blocked"
    );
    Ok(())
}

fn pair() -> Checkpoint {
    let first = Pixel {
        rgb: [1; 3],
        ..Pixel::default()
    };
    Checkpoint {
        board_size: (2, 1),
        pixels: vec![first, Pixel { x: 1, ..first }],
        ..Checkpoint::default()
    }
}

fn pending_pair() -> Result<Runtime> {
    let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
    let saved = pair();
    app.store.replace(&saved, false)?;
    let board = Board {
        width: 2,
        height: 1,
        rgb: vec![[0; 3]; 2],
        heat: None,
    };
    let mut job = Job::restore(saved, vec![Mark::Open; 2], &board)?;
    job.transition(0, Mark::Pending);
    job.transition(1, Mark::Pending);
    app.job = Some(job);
    app.pipeline = Some(Pipeline::new(Client::dry()));
    app.view.phase = Phase::Running;
    app.flush()?;
    Ok(app)
}

fn submission(app: &Runtime, index: usize) -> Result<Solution> {
    let job = app.job.as_ref().context("active job")?;
    let work = model::Work {
        generation: job.generation(),
        id: 1,
        pixel: job.pixel(index).context("target")?,
        challenge: Challenge {
            epoch: [0; 16],
            bits: 3,
            kib: 64,
        },
        start: 0,
        attempts: 1,
    };
    Ok(Solution {
        index,
        work,
        nonce: 0,
    })
}

fn enqueue(app: &mut Runtime, index: usize, reply: Reply) -> Result<()> {
    let solution = submission(app, index)?;
    let pipe = app.pipeline.as_mut().context("active pipeline")?;
    let _task = pipe.writes.spawn(async move {
        Receipt::Sent {
            solution,
            duration: Duration::ZERO,
            response: Ok(reply),
        }
    });
    Ok(())
}

#[tokio::test]
async fn receipt_wakes_a_stalled_publisher_and_stops_on_limit() -> Result<()> {
    use tokio::time::timeout;
    let mut app = pending_pair()?;
    enqueue(&mut app, 0, Reply::Limited(Duration::from_secs(60)))?;
    let ready = timeout(
        Duration::from_secs(2),
        Pipeline::next(app.pipeline.as_mut()),
    )
    .await??;
    app.progress(ready)?;
    ensure!(
        app.view.phase == Phase::Paused,
        "do not wait for another scheduler tick before applying HTTP 429"
    );
    ensure!(
        app.ensure_rate_limit().is_err(),
        "the wakeup must preserve the backoff"
    );
    Ok(())
}

#[tokio::test]
async fn no_wakeup_without_in_flight_work() {
    let mut pipe = Pipeline::new(Client::dry());
    let mut pending = pin!(Pipeline::next(Some(&mut pipe)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(
        pending.as_mut().poll(&mut context).is_pending(),
        "an empty pipeline must not busy-loop"
    );
}

#[tokio::test]
async fn requested_resume_never_uses_an_expired_auto_retry() -> Result<()> {
    let mut app = pending_pair()?;
    app.pause(Phase::Paused)?;
    app.pending_resume = Some(Phase::Paused);
    app.pause_until = Some(Instant::now());
    app.tick()?;
    ensure!(
        app.view.phase == Phase::Paused && !app.recovering,
        "queued manual resume must keep the preview confirmation"
    );
    Ok(())
}

fn outstanding_job() -> Result<Job> {
    let board = Board {
        width: 129,
        height: 1,
        rgb: vec![[0; 3]; 129],
        heat: None,
    };
    let pixels = (0..129)
        .map(|column| Pixel {
            x: column,
            y: 0,
            rgb: [1; 3],
        })
        .collect();
    let saved = Checkpoint {
        board_size: (129, 1),
        pixels,
        ..Checkpoint::default()
    };
    Job::restore(saved, vec![Mark::Open; 129], &board)
}

#[tokio::test]
async fn lan_leases_and_ready_work_share_the_prefetch_limit() -> Result<()> {
    let mut job = outstanding_job()?;
    let challenge = Challenge {
        epoch: [0; 16],
        bits: 3,
        kib: 64,
    };
    for index in job.fetch(128) {
        job.offer(index, challenge);
    }
    let assigned = job.assign("worker", 64);
    ensure!(assigned.len() == 64, "half the window is in the LAN");
    let mut pipe = Pipeline::new(Client::dry());
    pipe.prefetch(&mut job);
    ensure!(job.fetch(1) == [128], "do not price the 129th target yet");
    Ok(())
}

#[test]
fn pause_after_handoff_still_observes_the_receipt() {
    let mut response = Some(Poll::Pending);
    let request = poll_fn(|_| response.take().unwrap_or(Poll::Ready(Reply::Accepted)));
    let gate = Gate::default();
    let mut send = pin!(gate.start(None, request));
    let mut context = Context::from_waker(Waker::noop());
    assert!(
        send.as_mut().poll(&mut context).is_pending(),
        "POST handed off"
    );
    gate.stop();
    let receipt = send.as_mut().poll(&mut context);
    assert_eq!(
        receipt,
        Poll::Ready(Some(Reply::Accepted)),
        "keep the receipt"
    );
}

#[tokio::test]
async fn repeated_outage_requires_manual_resume() -> Result<()> {
    let mut app = pending_pair()?;
    for _ in 0..5 {
        app.backoff("timeout", None)?;
        app.recovering = true;
    }
    ensure!(
        app.view.phase == Phase::Paused,
        "manual resume still available"
    );
    ensure!(app.pause_until.is_none(), "no sixth automatic dispatch");
    Ok(())
}

#[tokio::test]
async fn obsolete_solution_does_not_log_or_send_a_write() -> Result<()> {
    let mut app = pending_pair()?;
    let mut stale = submission(&app, 0)?;
    stale.work.generation = !stale.work.generation;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let job = app.job.as_mut().context("job")?;
    job.transition(0, Mark::Open);
    pipe.verified.push_back(stale);
    ensure!(
        pipe.batch(job).is_empty(),
        "stale proof rejected before POST"
    );
    ensure!(job.pending() == 1, "no second pending intent");
    Ok(())
}

#[tokio::test]
async fn stop_before_first_poll_reopens_unsent_intent() -> Result<()> {
    let mut app = pending_pair()?;
    let sent = submission(&app, 0)?;
    let pipe = app.pipeline.as_mut().context("active pipeline")?;
    // An invalid name guarantees rejection if painting is attempted at all.
    pipe.submit(sent, "invalid!".into(), None);
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Open, Mark::Pending],
        "only the unsent intent reopens"
    );
    Ok(())
}

#[tokio::test]
async fn cluster_flag_prevents_submission_before_event_handling() -> Result<()> {
    let mut app = pending_pair()?;
    let sent = submission(&app, 0)?;
    let pipe = app.pipeline.as_mut().context("active pipeline")?;
    let blocked = Arc::new(AtomicBool::new(true));
    pipe.submit(sent, "invalid!".into(), Some(blocked));
    app.shutdown_writes().await?;
    let (_, marks) = app.store.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Open, Mark::Pending],
        "stale leader must not send"
    );
    Ok(())
}

#[tokio::test]
async fn stop_accounts_for_late_receipts_without_resuming() -> Result<()> {
    let mut app = pending_pair()?;
    enqueue(&mut app, 0, Reply::Accepted)?;
    enqueue(&mut app, 1, Reply::Limited(Duration::from_secs(60)))?;
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Accepted, Mark::Open],
        "both outcomes committed"
    );
    ensure!(app.ensure_rate_limit().is_err(), "late limit still applies");
    ensure!(
        app.pause_until.is_none(),
        "stop must never schedule recovery"
    );
    Ok(())
}

#[tokio::test]
async fn server_failure_keeps_uncertain_intent_and_late_success() -> Result<()> {
    let mut app = pending_pair()?;
    let first = submission(&app, 0)?;
    enqueue(&mut app, 1, Reply::Accepted)?;
    app.receipt(first, Ok(Reply::Server(503)))?;
    ensure!(app.view.phase == Phase::Paused, "server outage pauses work");
    ensure!(app.pause_until.is_some(), "bounded automatic recovery");
    app.shutdown_writes().await?;
    let (_, marks) = app.store.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Pending, Mark::Accepted],
        "never requeue an ambiguous POST"
    );
    Ok(())
}

#[tokio::test]
async fn shorter_late_limit_never_shortens_existing_pause() -> Result<()> {
    let mut app = pending_pair()?;
    let first = submission(&app, 0)?;
    enqueue(&mut app, 1, Reply::Limited(Duration::from_secs(1)))?;
    app.receipt(first, Ok(Reply::Limited(Duration::from_secs(90))))?;
    let original = app.limited_until.context("limit set")?;
    app.shutdown_writes().await?;
    ensure!(
        app.limited_until >= Some(original),
        "longest server delay wins"
    );
    Ok(())
}

#[tokio::test]
async fn rejection_stops_on_repeat_and_exposes_reason() -> Result<()> {
    let mut app = pending_pair()?;
    for index in 0..2 {
        let sent = submission(&app, index)?;
        app.receipt(sent, Ok(Reply::Invalid("bad proof".into())))?;
    }
    ensure!(
        app.view.phase == Phase::Stopped,
        "recurring rejection stops the pass"
    );
    ensure!(app.view.status.contains("bad proof"), "show the rejection");
    let (_, marks) = app.store.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Unresolved; 2], "no automatic replay");
    Ok(())
}

#[tokio::test]
async fn forbidden_cancels_automatic_recovery() -> Result<()> {
    let mut app = pending_pair()?;
    let sent = submission(&app, 0)?;
    app.receipt(sent, Ok(Reply::Closed("event ended".into())))?;
    ensure!(app.view.phase == Phase::Stopped, "forbidden is terminal");
    ensure!(
        app.view.status.contains("event ended"),
        "show server reason"
    );
    ensure!(app.pause_until.is_none(), "manual review required");
    Ok(())
}

#[tokio::test]
async fn missing_checkpoint_during_recovery_keeps_operator_session_alive() -> Result<()> {
    let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
    app.view.phase = Phase::Paused;
    app.pause_until = Some(Instant::now());
    app.tick()?;
    ensure!(
        app.view.phase == Phase::Stopped,
        "failed recovery stops only the pass"
    );
    ensure!(!app.recovering, "cannot auto-start another job");
    Ok(())
}
