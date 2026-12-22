use super::{Feed, Pipeline, Receipt, Report, Saved, Timed, gate::Gate};
use crate::Runtime;
use anyhow::{Context as _, Result, ensure};
use canvas::{Client, Conflict, Reply, Update};
use core::{
    future::{poll_fn, ready as completed},
    pin::pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll, Waker},
    time::Duration,
};
use engine::{Job, Solution};
use model::{Action, Board, Challenge, Phase, Pixel, Request};
use std::{
    path::Path,
    sync::{Arc, mpsc::sync_channel},
    time::Instant,
};
use storage::{Checkpoint, Mark, Store};
use tokio::{
    io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};

mod recovery;
mod sync;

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
        request: Request {
            position: Some((0, 0)),
            dry_run: true,
            ..Request::default()
        },
        board_size: (2, 1),
        size: (2, 1),
        pixels: vec![first, Pixel { x: 1, ..first }],
        ..Checkpoint::default()
    }
}

fn open_pair() -> Result<Runtime> {
    let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
    let saved = pair();
    app.store.idle()?.replace(&saved, false)?;
    let board = Board {
        width: 2,
        height: 1,
        rgb: vec![[0; 3]; 2],
        heat: None,
    };
    let mut job = Job::restore(saved, vec![Mark::Open; 2], &board)?;
    let _priced = job.fetch(2);
    app.job = Some(job);
    app.pipeline = Some(Pipeline::new(Client::dry()));
    app.view.phase = Phase::Running;
    app.view.resumable = true;
    Ok(app)
}

fn pending_pair() -> Result<Runtime> {
    let mut app = open_pair()?;
    let job = app.job.as_mut().context("job")?;
    job.transition(0, Mark::Pending);
    job.transition(1, Mark::Pending);
    app.store.idle()?.record(&job.changes())?;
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
        lane: job.paint_lane(index).context("target route")?,
    })
}

fn enqueue(app: &mut Runtime, index: usize, reply: Reply) -> Result<()> {
    let solution = submission(app, index)?;
    let pipe = app.pipeline.as_mut().context("active pipeline")?;
    let admitted = Instant::now();
    let _task = pipe.writes.spawn(async move {
        Receipt::Sent(
            solution,
            Timed::measure(admitted, completed(Ok(reply))).await,
        )
    });
    Ok(())
}

#[tokio::test]
async fn receipt_wakes_a_stalled_publisher_and_stops_on_limit() -> Result<()> {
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

type LivePair = (Runtime, mpsc::Sender<Update>);

fn live_pair() -> Result<LivePair> {
    let mut app = open_pair()?;
    let (sender, receiver) = mpsc::channel(8);
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed = Feed::new(receiver);
    let mut board = matching_first();
    board.rgb.fill([0; 3]);
    pipe.feed.install(board);
    app.synchronize()?;
    ensure!(app.view.synced, "initial read completed");
    Ok((app, sender))
}

#[tokio::test]
async fn periodic_read_allows_publication_without_waiting_for_the_board() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let first = submission(&app, 0)?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed.schedule_timer();
    pipe.approved.push_back(first);
    app.tick()?;
    ensure!(app.view.synced, "live stream remains authoritative");
    ensure!(app.view.refreshes == 1, "background GET started");
    let active = app.pipeline.as_ref().context("pipeline")?;
    ensure!(active.requests.len() == 1, "no duplicate snapshot");
    ensure!(active.writes.len() == 1, "no timer barrier on POST");
    ensure!(
        app.job.as_ref().context("job")?.pending() == 1,
        "track intent"
    );
    app.cancel_publications();
    Ok(())
}

#[tokio::test]
async fn a_rate_limit_revokes_an_unstarted_board_request() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    let plan = pipe.client.refresh().await?;
    pipe.read_board(plan, None);
    app.receipt(
        submission(&app, 0)?,
        Ok(Reply::Limited(Duration::from_secs(17))),
    )?;
    ensure!(app.view.phase == Phase::Paused, "pause all admissions");
    let draining = app.pipeline.as_mut().context("draining")?;
    let report = draining.requests.join_next().await.context("RGB")??;
    ensure!(matches!(report, Report::Colors(None)), "GET after 429");
    app.handle_report(report)?;
    app.metrics.refresh(&mut app.view);
    ensure!(app.view.http.board.total == 0, "no cancelled calls");
    ensure!(app.ensure_rate_limit().is_err(), "respect Retry-After");
    app.shutdown_writes().await
}

#[tokio::test]
async fn pass_cannot_retire_a_timer_merge_after_its_http_task_has_left() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed.schedule_timer();
    let job = app.job.as_mut().context("job")?;
    ensure!(
        pipe.feed.poll(job) == super::Action::Background,
        "timer due"
    );
    pipe.feed.install(matching_first());
    job.transition(0, Mark::Accepted);
    job.transition(1, Mark::Unresolved);
    app.complete_pass()?;
    let done = app.store.next().await.context("commit")??;
    let _saved = app.store.accept(done)?;
    app.complete_pass()?;
    ensure!(app.view.phase == Phase::Running, "merge still pending");
    app.synchronize()?;
    app.complete_pass()?;
    ensure!(app.view.phase == Phase::Finished, "release on completion");
    Ok(())
}

#[tokio::test]
async fn periodic_read_cannot_erase_a_later_confirmation() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let first = submission(&app, 0)?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed.submitted(first.work.pixel);
    pipe.feed.schedule_timer();
    app.synchronize()?;
    app.receipt(first, Ok(Reply::Accepted))?;
    let mut old = matching_first();
    old.rgb.fill([0; 3]);
    app.pipeline.as_mut().context("pipeline")?.feed.install(old);
    app.synchronize()?;
    ensure!(app.view.synced && app.view.refreshes == 1, "single read");
    let job = app.job.as_ref().context("job")?;
    ensure!(job.on_board() == 1 && job.accepted() == 1, "receipt wins");
    Ok(())
}

#[tokio::test]
async fn one_conflict_does_not_freeze_its_neighbour() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let first = submission(&app, 0)?;
    app.job
        .as_mut()
        .context("job")?
        .transition(0, Mark::Pending);
    app.receipt(first, Ok(Reply::Conflict(Conflict::default())))?;
    app.synchronize()?;
    ensure!(app.view.synced, "do not reload on one conflict");
    let job = app.job.as_mut().context("job")?;
    ensure!(job.pending() == 0 && job.deferred() == 1, "quarantine");
    ensure!(job.fetch(2).is_empty(), "no retry before a fresh board");
    let other = submission(&app, 1)?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    ensure!(pipe.requests.is_empty(), "no global read");
    pipe.verified.push_back(other);
    app.advance()?;
    let ready = app.pipeline.as_ref().context("pipeline")?;
    ensure!(ready.logging.len() == 1, "neighbour can still publish");
    Ok(())
}

#[tokio::test]
async fn conflict_tail_refreshes_once_and_skips_a_new_match() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    reject(&mut app, 0)?;
    reject(&mut app, 1)?;
    app.synchronize()?;
    app.synchronize()?;
    ensure!(
        app.view.synced,
        "the tail does not invalidate the rest of the canvas"
    );
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    ensure!(pipe.requests.len() == 1, "single coalesced refresh");
    pipe.feed.install(matching_first());
    app.synchronize()?;
    let job = app.job.as_mut().context("job")?;
    ensure!(job.deferred() == 0 && job.fetch(2) == [1], "reprice once");
    Ok(())
}

#[tokio::test]
async fn a_due_conflict_allows_an_unrelated_post_during_the_read() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    let other = submission(&app, 1)?;
    reject(&mut app, 0)?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.approved.push_back(other);
    pipe.feed.age_checks();
    app.tick()?;
    let active = app.pipeline.as_ref().context("pipeline")?;
    ensure!(
        app.view.synced && active.feed.background_active(),
        "409 halted work"
    );
    ensure!(active.writes.len() == 1, "neighbour must publish");
    ensure!(
        app.job.as_ref().context("job")?.deferred() == 1,
        "disputed point leaked"
    );
    app.cancel_publications();
    Ok(())
}

fn reject(app: &mut Runtime, index: usize) -> Result<()> {
    app.job
        .as_mut()
        .context("job")?
        .transition(index, Mark::Pending);
    app.receipt(
        submission(app, index)?,
        Ok(Reply::Conflict(Conflict::default())),
    )
}

#[tokio::test]
async fn later_conflict_does_not_use_an_older_snapshot() -> Result<()> {
    let (mut app, _stream) = live_pair()?;
    reject(&mut app, 0)?;
    app.pipeline.as_mut().context("pipeline")?.feed.age_checks();
    app.synchronize()?;
    reject(&mut app, 1)?;
    let mut old = matching_first();
    old.rgb.fill([1; 3]);
    install_read(&mut app, old)?;
    let job = app.job.as_ref().context("job")?;
    ensure!(
        job.on_board() == 1 && job.deferred() == 1,
        "late conflict was released or overwritten"
    );
    app.synchronize()?;
    ensure!(app.view.refreshes == 2, "separate follow-up snapshot");
    install_read(&mut app, matching_first())?;
    let active = app.job.as_mut().context("job")?;
    ensure!(active.fetch(2) == [1], "reprice the late miss once");
    ensure!(active.deferred() == 0, "no residual quarantine");
    Ok(())
}

#[tokio::test]
async fn reloading_during_a_conflict_still_closes_admission() -> Result<()> {
    let (mut app, sender) = live_pair()?;
    reject(&mut app, 0)?;
    app.pipeline.as_mut().context("pipe")?.feed.age_checks();
    app.synchronize()?;
    sender.try_send(Update::Reload)?;
    app.synchronize()?;
    ensure!(!app.view.synced, "reload must suspend publishing");
    install_read(&mut app, matching_first())?;
    ensure!(
        app.view.refreshes == 2 && !app.view.synced,
        "reload must supersede the old read"
    );
    ensure!(app.view.deferred == 1, "lost quarantine");
    install_read(&mut app, matching_first())?;
    ensure!(
        app.view.synced && app.view.deferred == 0,
        "recovered on fresh board"
    );
    Ok(())
}

fn install_read(app: &mut Runtime, board: Board) -> Result<()> {
    app.pipeline.as_mut().context("feed")?.feed.install(board);
    app.synchronize()
}

fn ready_pair() -> Result<Runtime> {
    let mut app = open_pair()?;
    let first = submission(&app, 0)?;
    let second = submission(&app, 1)?;
    app.pipeline
        .as_mut()
        .context("pipeline")?
        .verified
        .extend([first, second]);
    Ok(app)
}

fn logging_pair() -> Result<Runtime> {
    let mut app = ready_pair()?;
    app.advance()?;
    app.flush()?;
    Ok(app)
}

async fn acknowledge(app: &mut Runtime) -> Result<()> {
    let done = app.store.next().await.context("journal task")?;
    app.committed(done)
}

async fn pause_before_commit(app: &mut Runtime) -> Result<()> {
    enqueue(app, 0, Reply::Accepted)?;
    let ready = Pipeline::next(app.pipeline.as_mut()).await?;
    app.progress(ready)?;
    ensure!(
        app.job.as_ref().context("job")?.accepted() == 1,
        "lost result"
    );
    app.action(Action::Pause).await?;
    ensure!(
        app.view.phase == Phase::Paused,
        "pause must not wait for commit"
    );
    ensure!(app.drain_writes(), "do not let resume race storage");
    ensure!(
        app.action(Action::Finish).await.is_err(),
        "cannot erase active journal"
    );
    Ok(())
}

#[tokio::test]
async fn slow_storage_keeps_pause_and_results_responsive() -> Result<()> {
    let mut app = pending_pair()?;
    let (release, wait) = sync_channel(1);
    app.store.start(move |store| {
        wait.recv_timeout(Duration::from_secs(5))?;
        store.record(&[(1, Mark::Pending)])?;
        Ok(Saved::Progress)
    })?;
    pause_before_commit(&mut app).await?;
    release.send(())?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Accepted, Mark::Pending],
        "receipt not drained"
    );
    Ok(())
}

#[tokio::test]
async fn intent_batch_waits_for_its_commit_and_quit_reopens_unsent_points() -> Result<()> {
    let mut app = logging_pair()?;
    let pipe = app.pipeline.as_ref().context("pipeline")?;
    ensure!(
        pipe.writes.is_empty(),
        "POST started before durable acknowledgement"
    );
    let done = app.store.next().await.context("intent batch")??;
    let _saved = app.store.accept(done)?;
    let (_, before) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(
        before == [Mark::Pending; 2],
        "all intents committed together"
    );
    app.shutdown_writes().await?;
    let (_, after) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(after == [Mark::Open; 2], "quit lost an unsent intent");
    Ok(())
}

fn matching_first() -> Board {
    Board {
        width: 2,
        height: 1,
        rgb: vec![[1; 3], [0; 3]],
        heat: None,
    }
}

#[tokio::test]
async fn board_is_rechecked_between_logging_and_publication() -> Result<()> {
    let mut app = logging_pair()?;
    let (_sender, receiver) = mpsc::channel(1);
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed = Feed::new(receiver);
    pipe.feed.install(matching_first());
    acknowledge(&mut app).await?;
    let queued = app.pipeline.as_ref().context("pipeline")?;
    ensure!(
        queued.writes.len() == 1,
        "only the unchanged target should publish"
    );
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Matched, Mark::Open],
        "matched target resubmitted"
    );
    Ok(())
}

#[tokio::test]
async fn pause_during_intent_commit_drains_reopening_before_finish() -> Result<()> {
    let mut app = logging_pair()?;
    app.action(Action::Pause).await?;
    acknowledge(&mut app).await?;
    ensure!(
        app.action(Action::Finish).await.is_err(),
        "reopening not ordered"
    );
    acknowledge(&mut app).await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(
        marks == [Mark::Open; 2],
        "cancelled intents became ambiguous"
    );
    app.action(Action::Finish).await?;
    acknowledge(&mut app).await?;
    ensure!(!app.store.idle()?.unfinished()?, "finished job survived");
    ensure!(app.view.phase == Phase::Idle, "finish not reflected in UI");
    Ok(())
}

#[tokio::test]
async fn retry_follows_final_commit_and_resets_only_unresolved_points() -> Result<()> {
    let mut app = pending_pair()?;
    let job = app.job.as_mut().context("job")?;
    job.transition(0, Mark::Unresolved);
    job.transition(1, Mark::Accepted);
    let (_sender, receiver) = mpsc::channel(1);
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.feed = Feed::new(receiver);
    pipe.feed.install(matching_first());
    app.complete_pass()?;
    ensure!(app.action(Action::Retry).await.is_err(), "early retry");
    acknowledge(&mut app).await?;
    app.action(Action::Retry).await?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Open, Mark::Accepted], "bad retry set");
    Ok(())
}

#[tokio::test]
async fn rejected_intent_transaction_stops_pass_without_submitting() -> Result<()> {
    let mut app = ready_pair()?;
    app.store.idle()?.finish()?;
    app.advance()?;
    app.flush()?;
    acknowledge(&mut app).await?;
    ensure!(app.view.phase == Phase::Stopped, "journal error ignored");
    ensure!(
        app.pipeline.is_none() && app.job.is_none(),
        "uncommitted pass retained"
    );
    ensure!(app.pause_until.is_none(), "automatic retry on disk error");
    ensure!(
        app.view.status.contains("journal"),
        "missing persistence diagnostic"
    );
    Ok(())
}

fn check_detached_posts(app: &mut Runtime) -> Result<()> {
    app.metrics.refresh(&mut app.view);
    let posts = app.view.http.publish;
    ensure!(posts.total == 2, "both detached receipts");
    ensure!(posts.status.success == 1, "one accepted");
    let pass = app.view.pass_paints.context("lost pass counters")?;
    ensure!(
        pass.initial == 1 && pass.rework == 0,
        "late receipt missing"
    );
    ensure!(posts.status.limited == 1, "one limited");
    Ok(())
}

#[tokio::test]
async fn failed_journal_drains_late_limits_without_overwriting_pending() -> Result<()> {
    let mut app = pending_pair()?;
    enqueue(&mut app, 0, Reply::Limited(Duration::from_secs(120)))?;
    enqueue(&mut app, 1, Reply::Accepted)?;
    app.store.record(vec![(2, Mark::Matched)], Vec::new())?;
    acknowledge(&mut app).await?;
    ensure!(app.job.is_none(), "kept failed job");
    ensure!(app.drain_writes(), "dropped in-flight HTTP requests");
    ensure!(app.action(Action::Resume).await.is_err(), "early resume");
    let ready = Pipeline::next(app.pipeline.as_mut()).await?;
    app.progress(ready)?;
    app.shutdown_writes().await?;
    ensure!(app.ensure_rate_limit().is_err(), "Retry-After lost");
    check_detached_posts(&mut app)?;
    ensure!(app.pause_until.is_none(), "scheduled a failed pass");
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Pending; 2], "failed job wrote receipts");
    Ok(())
}

/// cancel-safe: yes; timeout drops the test listener and any accepted socket.
async fn accept_read(listener: TcpListener) -> Result<TcpStream> {
    let (mut socket, _) = listener.accept().await?;
    let mut request = BufReader::new(&mut socket).lines();
    while let Some(line) = request.next_line().await? {
        if line.is_empty() {
            break;
        }
    }
    Ok(socket)
}

/// cancel-safe: yes; the listener is local and no request is retried.
async fn refuse_read(mut socket: TcpStream) -> Result<()> {
    let reply = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 0\r\n\r\n";
    socket.write_all(reply).await?;
    Ok(())
}

async fn start_quote(app: &mut Runtime) -> Result<TcpStream> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    pipe.client = Client::local(
        &format!("http://{}", listener.local_addr()?),
        model::HttpMode::Auto,
    )?;
    pipe.schedule_quote(app.job.as_ref().context("job")?, 0, None);
    timeout(Duration::from_secs(3), accept_read(listener)).await?
}

#[tokio::test]
async fn failed_journal_waits_for_late_get_before_manual_resume() -> Result<()> {
    let mut app = pending_pair()?;
    let socket = start_quote(&mut app).await?;
    app.store.record(vec![(2, Mark::Matched)], Vec::new())?;
    acknowledge(&mut app).await?;
    ensure!(app.action(Action::Resume).await.is_err(), "raced GET");
    let limit = Duration::from_secs(3);
    timeout(limit, refuse_read(socket)).await??;
    let ready = timeout(limit, Pipeline::next(app.pipeline.as_mut())).await??;
    app.progress(ready)?;
    ensure!(!app.drain_writes(), "GET did not drain");
    ensure!(app.ensure_rate_limit().is_err(), "lost GET Retry-After");
    app.metrics.refresh(&mut app.view);
    let price = app.view.http.pricing;
    ensure!(price.total == 1 && price.status.limited == 1, "late GET");
    ensure!(app.pause_until.is_none(), "unexpected retry");
    Ok(())
}

#[tokio::test]
async fn preference_bursts_keep_the_last_values_at_shutdown() -> Result<()> {
    let mut app = pending_pair()?;
    for artist in ["one", "two", "three"] {
        app.action(Action::SetName(artist.into())).await?;
    }
    app.shutdown_writes().await?;
    let artist = app.store.idle()?.get::<String>("author")?;
    ensure!(artist.as_deref() == Some("three"), "last preference lost");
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

mod http;
mod stages;

#[test]
fn pause_or_sync_loss_after_handoff_still_observes_the_receipt() {
    preserve_receipt(Gate::suspend);
    preserve_receipt(Gate::stop);
}

fn preserve_receipt(close: impl FnOnce(&Gate)) {
    let mut response = Some(Poll::Pending);
    let request = poll_fn(|_| response.take().unwrap_or(Poll::Ready(Reply::Accepted)));
    let gate = Gate::default();
    let mut send = pin!(gate.start(None, request));
    let mut context = Context::from_waker(Waker::noop());
    assert!(
        send.as_mut().poll(&mut context).is_pending(),
        "POST handed off"
    );
    close(&gate);
    let receipt = send.as_mut().poll(&mut context);
    assert!(
        matches!(receipt, Poll::Ready(Ok(Reply::Accepted))),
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
    pipe.fill_outbox();
    pipe.batch(job);
    ensure!(pipe.logging.is_empty(), "stale proof rejected before POST");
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
    app.metrics.refresh(&mut app.view);
    ensure!(
        app.view.http.publish.total == 0,
        "unsent POST is not a call"
    );
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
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
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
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
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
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
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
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
        app.receipt(sent, Ok(Reply::Invalid("private proof".into())))?;
    }
    ensure!(
        app.view.phase == Phase::Stopped,
        "recurring rejection stops the pass"
    );
    http::check_safe_log(&app, "POST HTTP 400")?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Unresolved; 2], "no automatic replay");
    Ok(())
}

#[tokio::test]
async fn forbidden_cancels_automatic_recovery() -> Result<()> {
    let mut app = pending_pair()?;
    let sent = submission(&app, 0)?;
    app.receipt(sent, Ok(Reply::Closed("private event".into())))?;
    ensure!(app.view.phase == Phase::Stopped, "forbidden is terminal");
    http::check_safe_log(&app, "POST HTTP 403")?;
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
