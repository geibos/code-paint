use super::super::{Action, WRITE_WINDOW};
use super::{Feed, Pipeline, Runtime, acknowledge, submission};
use anyhow::{Context as _, Result, ensure};
use canvas::{Client, Update};
use engine::Job;
use model::{
    BatchKey, Board, Challenge, Node, Outcome, Phase, Pixel, Queues, Request, WaitReason, Work,
};
use std::path::Path;
use storage::{Checkpoint, Mark, Store};
use tokio::sync::mpsc;

const PRICE: Challenge = Challenge {
    epoch: [0; 16],
    bits: 8,
    kib: 1024,
};

fn blank(count: u16) -> Board {
    Board {
        width: u32::from(count),
        height: 1,
        rgb: vec![[0; 3]; usize::from(count)],
        heat: None,
    }
}

fn checkpoint(count: u16) -> Checkpoint {
    let size = (u32::from(count), 1);
    let pixel = |column| Pixel {
        x: column,
        y: 0,
        rgb: [1; 3],
    };
    Checkpoint {
        request: Request {
            position: Some((0, 0)),
            dry_run: true,
            ..Request::default()
        },
        board_size: size,
        size,
        pixels: (0..count).map(pixel).collect(),
        ..Checkpoint::default()
    }
}

fn row(count: u16) -> Result<Runtime> {
    let mut app = Runtime::isolated(Store::open(Path::new(":memory:"))?)?;
    let saved = checkpoint(count);
    app.store.idle()?.replace(&saved, false)?;
    let marks = vec![Mark::Open; usize::from(count)];
    app.job = Some(Job::restore(saved, marks, &blank(count))?);
    app.pipeline = Some(Pipeline::new(Client::dry()));
    app.view.phase = Phase::Running;
    app.view.synced = true;
    app.view.bits = PRICE.bits;
    app.view.kib = PRICE.kib;
    app.view.nodes = vec![Node {
        connected: true,
        capacity: 64,
        active_rate: 100.0 * 256.0 * 1024.0,
        ..Node::default()
    }];
    Ok(app)
}

type Active<'pass> = (&'pass mut Job, &'pass mut Pipeline);

fn active(app: &mut Runtime) -> Result<Active<'_>> {
    let job = app.job.as_mut().context("job")?;
    let pipe = app.pipeline.as_mut().context("pipeline")?;
    Ok((job, pipe))
}

fn price(job: &mut Job, count: usize) {
    for index in job.fetch(count) {
        job.offer(index, PRICE);
    }
}

#[tokio::test]
async fn pricing_continues_past_128_with_leases_outstanding() -> Result<()> {
    let mut app = row(129)?;
    let (job, _) = active(&mut app)?;
    price(job, 128);
    ensure!(job.assign("worker", 64).len() == 64, "half in flight");
    app.advance()?;
    let queues = app.queue_snapshot();
    ensure!(
        queues.pricing.used == 1,
        "price the last target while the LAN is busy"
    );
    ensure!(
        queues.ready.limit == 65,
        "budget cannot exceed remaining work"
    );
    Ok(())
}

#[tokio::test]
async fn two_seconds_of_active_capacity_or_calibration_at_the_current_price() -> Result<()> {
    let mut app = row(500)?;
    let initial = app.queue_snapshot();
    ensure!(initial.ready.limit == 200, "two seconds at 100 points/s");
    ensure!(initial.reason == WaitReason::Pricing, "waiting for quotes");
    let node = app.view.nodes.first_mut().context("executor")?;
    node.profile.cpu_hps = 32_000.0;
    node.active_rate = 0.0;
    ensure!(
        app.queue_snapshot().ready.limit == 250,
        "fallback calibration"
    );
    let (_, pipe) = active(&mut app)?;
    pipe.supply.quoted(Challenge { bits: 9, ..PRICE });
    ensure!(
        app.queue_snapshot().ready.limit == 125,
        "use the quoted surcharge"
    );
    Ok(())
}

#[tokio::test]
async fn publication_bounds_pricing_without_chasing_one_tick() -> Result<()> {
    let mut app = row(5000)?;
    app.view.nodes.first_mut().context("executor")?.active_rate = 1.0e12;
    app.view.accepted_history.push(1);
    ensure!(
        app.queue_snapshot().ready.limit == 4096,
        "ignore one sample"
    );
    app.view.accepted_history = vec![0, 80, 80, 80];
    ensure!(app.queue_snapshot().ready.limit == 160, "limited by Canvas");
    app.view.accepted_history.push(0);
    let reduced = app.queue_snapshot().ready.limit;
    ensure!(reduced == 120, "include quiet seconds without collapsing");
    app.view.accepted_history.extend([0; 6]);
    ensure!(app.queue_snapshot().ready.limit == 64, "one full window");
    app.advance()?;
    ensure!(app.queue_snapshot().pricing.used == 16, "fill GET slots");
    Ok(())
}

#[tokio::test]
async fn ready_reports_reduced_target_without_discarding_quotes() -> Result<()> {
    let mut app = row(4000)?;
    let (job, _) = active(&mut app)?;
    price(job, 3536);
    app.view.accepted_history = vec![48; 5];
    app.advance()?;
    let queues = app.queue_snapshot();
    ensure!(queues.ready.used == 3536, "retain quotes");
    ensure!(queues.ready.limit == 96, "show actual demand");
    ensure!(queues.pricing.used == 0, "no more GETs");
    Ok(())
}

#[tokio::test]
async fn a_quiet_minute_does_not_reset_established_publication_throttling() -> Result<()> {
    let mut app = row(5000)?;
    app.view.nodes.first_mut().context("executor")?.active_rate = 1.0e12;
    app.view.accepted_history = vec![0; 60];
    ensure!(app.queue_snapshot().ready.limit == 4096, "cold start");
    app.view.accepted_history = vec![48; 5];
    app.advance()?;
    ensure!(app.queue_snapshot().ready.limit == 96, "stable rate");
    app.view.accepted_history = vec![0; 60];
    ensure!(app.queue_snapshot().ready.limit == 64, "one worker window");
    app.view.accepted_history.fill(70);
    ensure!(app.queue_snapshot().ready.limit == 140, "recover");
    Ok(())
}

#[tokio::test]
async fn slow_receipts_do_not_reduce_four_hosts_to_a_single_pixel() -> Result<()> {
    let mut app = row(5000)?;
    app.view.accepted_history = vec![1; 5];
    let host = app.view.nodes.first().context("node")?.clone();
    app.view.nodes = (0..5)
        .map(|number| Node {
            id: number.to_string(),
            connected: number < 4,
            ..host.clone()
        })
        .collect();
    ensure!(app.queue_snapshot().ready.limit == 256, "four full windows");
    app.view.nodes[0].capacity = 0;
    ensure!(
        app.queue_snapshot().ready.limit == 192,
        "omit calibrating devices"
    );
    Ok(())
}

fn reply(work: Work) -> Outcome {
    Outcome {
        generation: work.generation,
        id: work.id,
        nonce: Some(work.start),
        hashes: 1,
    }
}

fn expire_and_reissue(job: &mut Job, work: Work) -> Result<()> {
    job.revoke_batch("worker", BatchKey::from(&work));
    let mut candidate = None;
    let stale = job.resolve_batch("worker", &[reply(work)], |proof| candidate = Some(proof));
    ensure!(!stale, "late result");
    let next = job.assign("worker", 1).pop().context("second lease")?;
    let empty = Outcome {
        nonce: None,
        hashes: next.attempts,
        ..reply(next)
    };
    let valid = job.resolve_batch("worker", &[empty], |proof| candidate = Some(proof));
    ensure!(
        valid && candidate.is_none(),
        "obsolete or empty result entered verification"
    );
    Ok(())
}

#[tokio::test]
async fn expiration_and_empty_replies_reuse_prices_at_the_hard_limit() -> Result<()> {
    let mut app = row(4097)?;
    app.view.nodes.first_mut().context("executor")?.active_rate = 1.0e12;
    let (job, _) = active(&mut app)?;
    price(job, 4096);
    let work = job.assign("worker", 1).pop().context("lease")?;
    app.advance()?;
    ensure!(app.queue_snapshot().pricing.used == 0, "reserve room");
    let (pass, _) = active(&mut app)?;
    expire_and_reissue(pass, work)?;
    let returned = app.queue_snapshot();
    ensure!(returned.ready.used == 4096, "no price lost");
    ensure!(returned.computing.used == 0, "no stale leases");
    Ok(())
}

#[tokio::test]
async fn waiting_tracks_synchronization_and_the_active_pass() -> Result<()> {
    let mut app = row(1)?;
    let (job, _) = active(&mut app)?;
    price(job, 1);
    let ready = app.queue_snapshot();
    ensure!(ready.reason == WaitReason::Scheduler, "work ready");
    app.view.synced = false;
    ensure!(
        app.queue_snapshot().reason == WaitReason::Sync,
        "wait for sync"
    );
    app.view.phase = Phase::Stopped;
    ensure!(
        app.queue_snapshot() == Queues::default(),
        "clear stale counts"
    );
    Ok(())
}

fn fill_return_slots(job: &mut Job, pipe: &mut Pipeline, limit: usize) -> Result<()> {
    price(job, limit.saturating_add(1));
    let mut returned = Vec::new();
    while pipe.dispatch_room(job) != 0 {
        let assigned = job.assign("fleet", pipe.dispatch_room(job));
        ensure!(!assigned.is_empty(), "dispatch must progress");
        let replies: Vec<_> = assigned.into_iter().map(reply).collect();
        returned.push(replies);
    }
    ensure!(
        job.leased() == limit && job.available() == 1,
        "stop at the return bound"
    );
    for replies in returned.iter().rev() {
        let valid = job.resolve_batch("fleet", replies, |proof| pipe.verify(proof));
        ensure!(valid, "all full replies must fit");
        ensure!(pipe.dispatch_room(job) == 0, "retain credit");
    }
    Ok(())
}

#[tokio::test]
async fn all_return_slots_leased_block_dispatch_on_compute_not_scheduler() -> Result<()> {
    let mut app = row(2048)?;
    let limit = app.queue_snapshot().verify.limit;
    let (job, pipe) = active(&mut app)?;
    price(job, limit.saturating_add(1));
    while pipe.dispatch_room(job) != 0 {
        let batch = job.assign("fleet", pipe.dispatch_room(job));
        ensure!(!batch.is_empty(), "reserve all return slots");
    }
    let queues = app.queue_snapshot();
    ensure!(queues.ready.used == 1, "waiting work");
    ensure!(queues.reason == WaitReason::Compute, "leases full");
    Ok(())
}

#[tokio::test]
async fn simultaneous_replies_fit_and_full_verification_still_allows_pricing() -> Result<()> {
    let mut app = row(2048)?;
    let limit = app.queue_snapshot().verify.limit;
    let (job, pipe) = active(&mut app)?;
    fill_return_slots(job, pipe, limit)?;
    let queues = app.queue_snapshot();
    ensure!(queues.verify.used == limit, "full return queue");
    ensure!(queues.computing.used == 0, "no double counting");
    ensure!(queues.reason == WaitReason::Verify, "proof backlog");
    app.view.synced = false;
    ensure!(
        app.queue_snapshot().reason == WaitReason::Sync,
        "sync first"
    );
    app.view.synced = true;
    app.advance()?;
    let filling = app.queue_snapshot();
    ensure!(filling.pricing.used == 16, "independent GETs");
    ensure!(filling.verify.used == limit, "count active checks");
    Ok(())
}

fn verified(app: &mut Runtime, index: usize) -> Result<()> {
    let solution = submission(app, index)?;
    let (_, pipe) = active(app)?;
    pipe.verified.push_back(solution);
    Ok(())
}

// Acknowledge separate SQLite commits without servicing the POSTs between them.
async fn commit_outbox(app: &mut Runtime, start: usize, end: usize) -> Result<()> {
    for index in start..end {
        verified(app, index)?;
    }
    let (job, pipe) = active(app)?;
    pipe.fill_outbox();
    pipe.batch(job);
    app.flush()?;
    let done = app.store.next().await.context("intent commit")??;
    let _saved = app.store.accept(done)?;
    let (_, committed) = active(app)?;
    committed.approve();
    Ok(())
}

async fn fill_stages(app: &mut Runtime) -> Result<()> {
    let limits = app.queue_snapshot();
    let publish = limits.publish.limit;
    let verified_count = limits.journal.limit.saturating_sub(WRITE_WINDOW + 1);
    let split = publish.saturating_add(verified_count);
    let end = split.saturating_add(limits.verify.limit);
    let (job, _) = active(app)?;
    let _priced = job.fetch(end.saturating_add(1));
    job.offer(end, PRICE);
    commit_outbox(app, 0, 1).await?;
    commit_outbox(app, 1, publish).await?;
    for index in publish..split {
        verified(app, index)?;
    }
    for index in split..end {
        let solution = submission(app, index)?;
        active(app)?.1.verify(solution);
    }
    Ok(())
}

fn free_one_outbox_slot(app: &mut Runtime) -> Result<()> {
    let (job, pipe) = active(app)?;
    let pixel = job.pixel(0).context("first committed pixel")?;
    job.observe(pixel);
    pipe.publish(job, None);
    pipe.batch(job);
    ensure!(pipe.logging.len() == 1, "only the match freed outbox space");
    app.flush()
}

#[tokio::test]
async fn reservations_propagate_the_blocking_stage_and_preserve_commits() -> Result<()> {
    let mut app = row(2048)?;
    fill_stages(&mut app).await?;
    let (job, pipe) = active(&mut app)?;
    pipe.batch(job);
    ensure!(pipe.logging.is_empty(), "full outbox");
    pipe.check_proofs();
    ensure!(pipe.verifying == 1, "only one journal slot left");
    let full = app.queue_snapshot();
    ensure!(full.reason == WaitReason::Publish, "outbox full");
    free_one_outbox_slot(&mut app)?;
    let committing = app.queue_snapshot();
    ensure!(committing.reason == WaitReason::Journal, "commit");
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    let (first, rest) = marks.split_first().context("first commit")?;
    ensure!(*first == Mark::Matched, "revalidate the earlier commit");
    ensure!(rest.iter().all(|mark| *mark == Mark::Open), "stray Pending");
    Ok(())
}

const STALLED_POINTS: usize = WRITE_WINDOW + 2;

async fn stall_posts() -> Result<Runtime> {
    let count = u16::try_from(STALLED_POINTS)?;
    let mut app = row(count)?;
    let (_sender, receiver) = mpsc::channel(1);
    let (job, pipe) = active(&mut app)?;
    let _priced = job.fetch(STALLED_POINTS);
    pipe.feed = Feed::new(receiver);
    pipe.feed.install(blank(count));
    for index in 0..=WRITE_WINDOW {
        verified(&mut app, index)?;
    }
    app.advance()?;
    app.flush()?;
    let (_, waiting) = active(&mut app)?;
    ensure!(waiting.writes.is_empty(), "no POST before commit");
    verified(&mut app, WRITE_WINDOW + 1)?;
    acknowledge(&mut app).await?;
    Ok(app)
}

fn last_slice(app: &mut Runtime) -> Result<()> {
    let (job, pipe) = active(app)?;
    job.transition(
        0,
        Mark::Budget {
            slices: 3,
            conflicts: 0,
            revoked: 0,
        },
    );
    price(job, 1);
    let work = job.assign("worker", 1).pop().context("last slice")?;
    let valid = job.resolve_batch("worker", &[reply(work)], |proof| {
        pipe.verified.push_back(proof);
    });
    ensure!(valid, "verified final slice");
    Ok(())
}

async fn before_first_poll(app: &mut Runtime) -> Result<mpsc::Sender<Update>> {
    let (sender, receiver) = mpsc::channel(1);
    let (_, pipe) = active(app)?;
    pipe.feed = Feed::new(receiver);
    pipe.feed.install(blank(1));
    app.synchronize()?;
    last_slice(app)?;
    app.advance()?;
    app.flush()?;
    acknowledge(app).await?;
    let (job, pending) = active(app)?;
    ensure!(job.pending() == 1, "in-flight intent");
    ensure!(pending.writes.len() == 1, "POST task submitted");
    Ok(sender)
}

async fn collect_deferred(app: &mut Runtime) -> Result<()> {
    let (job, pipe) = active(app)?;
    let unsent = pipe.writes.join_next().await.context("deferred POST")??;
    ensure!(job.pending() == 1, "wait for the gate result");
    app.record_receipt(unsent)?;
    let (pass, waiting) = active(app)?;
    ensure!(pass.pending() == 0, "allow a refresh");
    ensure!(pass.unresolved() == 0, "preserve last slice");
    ensure!(waiting.approved.len() == 1, "proof retained");
    ensure!(app.view.phase == Phase::Running, "automatic sync");
    Ok(())
}

#[tokio::test]
async fn reload_before_first_poll_rechecks_the_last_slice_without_a_post() -> Result<()> {
    let mut app = row(1)?;
    let sender = before_first_poll(&mut app).await?;
    sender.try_send(Update::Reload)?;
    app.synchronize()?;
    ensure!(!app.view.synced, "wait for outstanding writes");
    collect_deferred(&mut app).await?;
    let (job, pipe) = active(&mut app)?;
    let action = pipe.feed.poll(job);
    ensure!(action == Action::Refresh, "refresh unblocked");
    let mut board = blank(1);
    board.rgb.fill([1; 3]);
    pipe.feed.install(board);
    app.synchronize()?;
    app.advance()?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Matched], "no POST on match");
    Ok(())
}

#[tokio::test]
async fn resync_cannot_reactivate_the_old_task_and_submits_a_fresh_one() -> Result<()> {
    let mut app = row(1)?;
    let _sender = before_first_poll(&mut app).await?;
    let (_, pipe) = active(&mut app)?;
    pipe.feed.invalidate();
    pipe.feed.install(blank(1));
    app.synchronize()?;
    collect_deferred(&mut app).await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Pending], "retain durable permit");
    app.advance()?;
    let (job, resumed) = active(&mut app)?;
    ensure!(job.pending() == 1, "resubmitted");
    ensure!(resumed.writes.len() == 1, "exactly one POST");
    app.shutdown_writes().await
}

#[tokio::test]
async fn near_capacity_posts_with_a_backlog_do_not_hide_ready_work() -> Result<()> {
    let mut app = row(270)?;
    let (job, _) = active(&mut app)?;
    let _fetched = job.fetch(270);
    job.offer(269, PRICE);
    commit_outbox(&mut app, 0, 256).await?;
    let (_, active_pipe) = active(&mut app)?;
    active_pipe.approved.truncate(60);
    ensure!(
        active_pipe.post_backlog(),
        "60 of 64 reserved during refill"
    );
    commit_outbox(&mut app, 256, 260).await?;
    ensure!(
        app.queue_snapshot().reason == WaitReason::Scheduler,
        "dispatch still possible"
    );
    Ok(())
}

async fn reserved_full_window() -> Result<Runtime> {
    let mut app = row(1026)?;
    let (job, pipe) = active(&mut app)?;
    let _priced = job.fetch(1026);
    pipe.posts = super::super::pressure::HttpWindow::new(1024, 1024);
    for (start, end) in [(0, 400), (400, 800), (800, 1026)] {
        commit_outbox(&mut app, start, end).await?;
    }
    let (_, reserved) = active(&mut app)?;
    ensure!(
        reserved.approved.len() == 1024,
        "old fixed buffer clipped admission"
    );
    Ok(app)
}

#[tokio::test]
async fn full_sized_window_reserves_every_intent_but_no_more() -> Result<()> {
    let mut app = reserved_full_window().await?;
    let (job, pipe) = active(&mut app)?;
    pipe.posts = super::super::pressure::HttpWindow::new(64, 1024);
    pipe.publish(job, None);
    pipe.batch(job);
    ensure!(
        pipe.writes.len() == 64 && pipe.approved.len() == 960,
        "drain under smaller limit"
    );
    ensure!(pipe.logging.is_empty(), "no new intents until drain");
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    let (_, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(
        marks.iter().all(|mark| *mark == Mark::Open),
        "stranded intent"
    );
    Ok(())
}

#[tokio::test]
async fn only_immediate_posts_are_ambiguous_after_crash() -> Result<()> {
    let mut app = stall_posts().await?;
    ensure!(!app.store.busy(), "no speculative Pending");
    let (saved, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    let board = blank(u16::try_from(STALLED_POINTS)?);
    let mut recovered = Job::restore(saved, marks, &board)?;
    ensure!(recovered.unresolved() == WRITE_WINDOW, "only active HTTP");
    let reserve = [WRITE_WINDOW, WRITE_WINDOW + 1];
    ensure!(
        recovered.fetch(STALLED_POINTS) == reserve,
        "restore queued proofs"
    );
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await
}

fn check_stalled_queues(app: &Runtime) -> Result<()> {
    let blocked = app.pipeline.as_ref().context("pipeline")?;
    ensure!(blocked.writes.len() == WRITE_WINDOW, "full HTTP window");
    ensure!(blocked.approved.is_empty(), "no speculative commit");
    ensure!(blocked.logging.is_empty(), "all HTTP slots in use");
    let queues = app.queue_snapshot();
    ensure!(queues.publish.used == STALLED_POINTS, "including reserve");
    let posts = super::http::slots(app)?.publish.slots;
    ensure!(posts.used == WRITE_WINDOW, "exclude reserve from HTTP");
    ensure!(posts.limit == WRITE_WINDOW, "show POST admission cap");
    ensure!(queues.journal.used == 0, "no duplicate counts");
    ensure!(queues.reason == WaitReason::Tail, "all points are draining");
    Ok(())
}

#[tokio::test]
async fn stalled_posts_keep_the_reserve_recoverable_and_stop_reopens_intents() -> Result<()> {
    let mut app = stall_posts().await?;
    check_stalled_queues(&app)?;
    app.pause(Phase::Stopped)?;
    app.shutdown_writes().await?;
    let (saved, marks) = app.store.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Open; STALLED_POINTS], "reopen unsent");
    let board = blank(u16::try_from(STALLED_POINTS)?);
    let mut recovered = Job::restore(saved, marks, &board)?;
    let restored = recovered.fetch(STALLED_POINTS);
    ensure!(restored.into_iter().eq(0..STALLED_POINTS), "recover once");
    Ok(())
}
