use super::{Action, Feed, UPDATE_BUDGET};
use canvas::Update;
use core::time::Duration;
use engine::Job;
use model::{Board, Challenge, Outcome, Pixel};
use storage::{Checkpoint, Mark};
use tokio::sync::mpsc;

const TARGET: Pixel = Pixel {
    x: 0,
    y: 0,
    rgb: [7; 3],
};

const CHALLENGE: Challenge = Challenge {
    epoch: [7; 16],
    bits: 8,
    kib: 1024,
};

fn blank() -> Board {
    Board {
        width: 1,
        height: 1,
        rgb: vec![[0; 3]],
        heat: None,
    }
}

fn job() -> Job {
    let saved = Checkpoint {
        board_size: (1, 1),
        pixels: vec![TARGET],
        ..Checkpoint::default()
    };
    Job::restore(saved, vec![Mark::Open], &blank()).expect("one open target")
}

type Sender = mpsc::Sender<Update>;

fn subscription() -> (Sender, Feed) {
    let (sender, receiver) = mpsc::channel(8);
    (sender, Feed::new(receiver))
}

fn connected(job: &mut Job) -> (Sender, Feed) {
    let (sender, mut feed) = subscription();
    assert!(!feed.can_compute(), "no prior session");
    assert_eq!(feed.sync_detail(), "connect: ws", "waiting for handshake");
    assert_eq!(
        feed.poll(job),
        Action::Wait,
        "do not read before WS handshake"
    );
    sender.try_send(Update::Connected).expect("handshake");
    assert_eq!(feed.poll(job), Action::Refresh, "read after subscribing");
    (sender, feed)
}

fn live(job: &mut Job) -> (Sender, Feed) {
    let (sender, mut feed) = connected(job);
    assert!(!feed.can_compute(), "first snapshot is mandatory");
    feed.install(blank());
    assert!(!feed.take_refreshed(), "not applied yet");
    assert_eq!(feed.poll(job), Action::Ready, "initial sync");
    assert_eq!(feed.sync_detail(), "", "no wait while live");
    (sender, feed)
}

#[test]
fn change_during_snapshot_prevents_duplicate_publication() {
    let mut job = job();
    let (sender, mut feed) = connected(&mut job);
    sender
        .try_send(Update::Pixel(TARGET))
        .expect("concurrent edit");
    assert_eq!(
        feed.poll(&mut job),
        Action::Wait,
        "only one snapshot at a time"
    );
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "caught up");
    assert!(
        job.fetch(1).is_empty(),
        "WS update supersedes older snapshot"
    );
}

#[test]
fn continuous_invalidation_eventually_stops_reading() {
    let mut job = job();
    let (sender, mut feed) = connected(&mut job);
    for _ in 0..4 {
        sender.try_send(Update::Reload).expect("still subscribed");
        feed.install(blank());
        let action = feed.poll(&mut job);
        if action == Action::Disconnected {
            return;
        }
        assert_eq!(
            action,
            Action::Refresh,
            "never publish on an invalid snapshot"
        );
    }
    panic!("an uninterrupted reload storm must enter bounded backoff");
}

#[test]
fn invalidation_during_read_does_not_unblock_writes() {
    let (sender, mut feed) = subscription();
    let mut job = job();
    sender.try_send(Update::Connected).expect("handshake");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "first request");
    sender.try_send(Update::Reload).expect("invalidation");
    feed.install(blank());
    assert_eq!(
        feed.poll(&mut job),
        Action::Refresh,
        "reload requires another snapshot"
    );
    drop(sender);
    feed.install(blank());
    assert_eq!(
        feed.poll(&mut job),
        Action::Disconnected,
        "old connection cannot recover sync"
    );
}

#[test]
fn hard_invalidation_does_not_overlap_or_install_an_obsolete_read() {
    let mut job = job();
    let (_sender, mut feed) = connected(&mut job);
    feed.invalidate();
    assert_eq!(feed.poll(&mut job), Action::Wait, "one HTTP read at a time");
    let mut obsolete = blank();
    obsolete.rgb.fill(TARGET.rgb);
    feed.install(obsolete);
    assert_eq!(feed.poll(&mut job), Action::Refresh, "replace the old read");
    assert_eq!(job.on_board(), 0, "never apply the obsolete board");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "replacement is valid");
}

#[test]
fn refresh_notification_belongs_to_the_poll_that_finished_replay() {
    let mut job = job();
    let (sender, mut feed) = live(&mut job);
    sender.try_send(Update::Pixel(TARGET)).expect("next tick");
    assert!(feed.take_refreshed(), "do not lose the completed snapshot");
    assert!(!feed.take_refreshed(), "only once");
    assert_eq!(feed.poll(&mut job), Action::Ready, "live edit");
    assert!(!feed.take_refreshed(), "not a new snapshot");

    feed.invalidate();
    assert_eq!(feed.poll(&mut job), Action::Refresh, "next read");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "another snapshot");
    assert_eq!(feed.poll(&mut job), Action::Ready, "another tick");
    assert!(!feed.take_refreshed(), "do not release newer conflicts");
}

#[test]
fn conflict_check_keeps_the_stream_live_and_reprices_exactly_once() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    assert_eq!(job.fetch(1), [0], "initial request");
    conflict(&mut feed, &mut job, 0);
    assert_eq!(feed.poll(&mut job), Action::Background, "check the tail");
    assert!(feed.can_compute(), "prior session is still valid");
    assert_eq!(feed.sync_detail(), "409: read", "actual cause");
    assert_eq!(feed.poll(&mut job), Action::Ready, "no duplicate read");
    assert!(job.fetch(1).is_empty(), "only disputed point waits");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "applied");
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready, "still live");
    assert_eq!(job.fetch(2), [0], "reprice only the miss");
    assert_eq!(feed.poll(&mut job), Action::Ready, "no duplicate refresh");
}

fn conflict(feed: &mut Feed, job: &mut Job, index: usize) {
    job.intent_logged(index);
    job.conflict(index);
    feed.conflict(index);
}

#[tokio::test]
async fn unrelated_publication_permits_survive_conflict_checks() {
    let mut job = job();
    let (sender, mut feed) = live(&mut job);
    let old = feed.gate().clone();
    let _ = job.fetch(1);
    conflict(&mut feed, &mut job, 0);
    assert_eq!(feed.poll(&mut job), Action::Background, "read");
    assert!(
        old.start(None, async {}).await.is_ok(),
        "unrelated permit remains valid"
    );
    sender
        .try_send(Update::Pixel(TARGET))
        .expect("newer WS color");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready, "still live");
    assert!(!feed.take_refreshed(), "not a global sync");
    assert!(job.complete() && job.fetch(1).is_empty(), "WS match wins");
}

fn timed_read(job: &mut Job) -> (Sender, Feed) {
    let (sender, mut feed) = live(job);
    feed.schedule_timer();
    assert_eq!(feed.poll(job), Action::Background, "periodic snapshot");
    assert!(
        feed.background_active(),
        "read must finish before pass ends"
    );
    assert!(feed.can_compute(), "timer does not stop priced work");
    assert_eq!(feed.sync_detail(), "timer: read", "periodic read");
    (sender, feed)
}

fn retry_due(feed: &mut Feed, delay: Duration) {
    let super::State::Retry(since) = &mut feed.state else {
        panic!("expected a pending background retry");
    };
    *since = since.checked_sub(delay).expect("age retry");
}

#[test]
fn repeated_review_failures_preserve_conflicts_until_a_fresh_read() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    let _ = job.fetch(1);
    conflict(&mut feed, &mut job, 0);
    feed.review();
    assert_eq!(feed.poll(&mut job), Action::Background);
    for seconds in [1, 2, 4, 8, 16, 30, 30] {
        let delay = Duration::from_secs(seconds);
        assert_eq!(feed.retry_background(), Some(delay));
        assert_eq!(feed.poll(&mut job), Action::Ready);
        assert_eq!(feed.confirm_ready(&mut job), Action::Ready);
        assert!(!feed.take_review() && job.fetch(1).is_empty());
        retry_due(&mut feed, delay);
        assert_eq!(feed.poll(&mut job), Action::Background);
    }
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready);
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready);
    assert!(feed.take_review());
    assert_eq!(job.fetch(1), [0]);
}

#[test]
fn retry_keeps_ws_live_and_tracks_edits_against_the_new_read_only() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    let delay = feed.retry_background().expect("retry");
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    assert_eq!(feed.poll(&mut job), Action::Ready);
    assert_eq!(job.on_board(), 1);
    retry_due(&mut feed, delay);
    assert_eq!(feed.poll(&mut job), Action::Background);
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready);
    assert_eq!(
        job.on_board(),
        0,
        "pre-retry edit cannot mask a newer snapshot"
    );
    feed.review();
    assert_eq!(feed.poll(&mut job), Action::Background);
    assert_eq!(feed.retry_background(), Some(Duration::from_secs(1)));
    drop(sender);
    assert_eq!(feed.poll(&mut job), Action::Disconnected);
}

#[tokio::test]
async fn a_review_cannot_reuse_a_timer_started_before_it_was_requested() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    feed.review();
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Background, "start fresh read");
    assert!(!feed.take_review(), "old timer is not a repair check");
    let permitted = feed.gate().start(None, async {}).await;
    assert!(permitted.is_ok(), "other work can continue");
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "applied");
    assert!(feed.take_review(), "new check merged");
    assert!(!feed.take_review(), "only once");
    assert!(!feed.take_refreshed(), "not a conflict barrier");
    assert_eq!(job.on_board(), 1, "intervening edit wins over stale RGB");
}

fn painted() -> Board {
    let mut board = blank();
    board.rgb.fill(TARGET.rgb);
    board
}

fn spend_last_slice(job: &mut Job) {
    assert_eq!(job.fetch(1), [0], "missing target");
    job.offer(0, CHALLENGE);
    for _ in 0..4 {
        let work = job.assign("one", 1).pop().expect("next slice");
        let miss = Outcome {
            generation: work.generation,
            id: work.id,
            hashes: work.attempts,
            nonce: None,
        };
        assert!(
            job.resolve_batch("one", &[miss], |_| panic!("proof")),
            "miss"
        );
    }
    assert_eq!(job.unresolved(), 1, "exhausted");
}

#[test]
fn timer_reconciles_final_empty_slice_with_the_merged_color() {
    for (snapshot, edit, unresolved) in [
        (painted(), None, 0),
        (blank(), Some(TARGET), 0),
        (painted(), Some(Pixel::default()), 1),
    ] {
        let mut job = job();
        let (sender, mut feed) = timed_read(&mut job);
        spend_last_slice(&mut job);
        feed.install(snapshot);
        assert!(feed.background_active(), "must still apply the board");
        if let Some(pixel) = edit {
            sender.try_send(Update::Pixel(pixel)).expect("latest edit");
        }
        assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
        assert_eq!(job.unresolved(), unresolved, "final color determines retry");
        assert!(!feed.background_active(), "pass can finish");
        assert!(!feed.take_refreshed(), "not a 409 release");
    }
}

#[test]
fn timer_does_not_start_after_the_final_slice() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    spend_last_slice(&mut job);
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Ready, "no extra GET");
    assert!(!feed.background_active(), "no new work on completion");
}

#[tokio::test]
async fn timer_neither_drains_writes_nor_loses_a_receipt_during_read() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    let gate = feed.gate().clone();
    job.intent_logged(0);
    feed.submitted(TARGET);
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Background, "no drain");
    assert!(gate.start(None, async {}).await.is_ok(), "old permit valid");
    assert_eq!(feed.poll(&mut job), Action::Ready, "only one GET");
    job.transition(0, Mark::Accepted);
    feed.accepted(&mut job, TARGET);
    assert_eq!(job.on_board(), 1, "apply receipt immediately");
    feed.install(blank());
    assert!(gate.start(None, async {}).await.is_ok(), "no apply barrier");
    assert_eq!(feed.poll(&mut job), Action::Ready, "keep publishing");
    assert_eq!(job.on_board(), 1, "stale GET cannot undo success");
    assert!(!feed.take_refreshed(), "no conflict release");
    assert_eq!(feed.sync_detail(), "", "ordinary live session");
}

#[test]
fn timer_observes_ws_immediately_and_protects_only_the_current_read() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    sender.try_send(Update::Pixel(TARGET)).expect("edited");
    assert_eq!(feed.poll(&mut job), Action::Ready, "live while reading");
    assert_eq!(job.on_board(), 1, "no delayed replay");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
    assert_eq!(job.on_board(), 1, "WS wins over snapshot");
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Background, "next read");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "next merge");
    assert_eq!(job.on_board(), 0, "untouched since second GET");
}

#[test]
fn same_color_ws_edit_beats_both_a_late_receipt_and_an_older_timer() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    job.intent_logged(0);
    feed.submitted(TARGET);
    sender
        .try_send(Update::Pixel(Pixel::default()))
        .expect("erase");
    assert_eq!(feed.poll(&mut job), Action::Ready, "observed erase");
    job.transition(0, Mark::Accepted);
    feed.accepted(&mut job, TARGET);
    assert_eq!(job.on_board(), 0, "no resurrection by receipt");
    feed.install(painted());
    assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
    assert_eq!(job.on_board(), 0, "no resurrection by timer");
}

#[test]
fn late_receipt_protects_an_already_observed_coordinate_across_timer_start() {
    let mut job = job();
    let (sender, mut feed) = live(&mut job);
    job.intent_logged(0);
    feed.submitted(TARGET);
    sender
        .try_send(Update::Pixel(Pixel::default()))
        .expect("erase");
    assert_eq!(feed.poll(&mut job), Action::Ready, "WS before timer");
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Background, "timer started");
    job.transition(0, Mark::Accepted);
    feed.accepted(&mut job, TARGET);
    feed.install(painted());
    assert_eq!(feed.poll(&mut job), Action::Ready, "timer complete");
    assert_eq!(job.on_board(), 0, "receipt protects the newer WS color");
}

#[test]
fn ws_after_receipt_wins_without_replaying_the_receipt() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    job.intent_logged(0);
    feed.submitted(TARGET);
    job.transition(0, Mark::Accepted);
    feed.accepted(&mut job, TARGET);
    feed.install(painted());
    sender
        .try_send(Update::Pixel(Pixel::default()))
        .expect("erase");
    assert_eq!(
        feed.poll(&mut job),
        Action::Ready,
        "process WS before merge"
    );
    assert_eq!(job.on_board(), 0, "latest edit wins");
    assert_eq!(job.accepted(), 1, "accepted pass remains final");
}

#[tokio::test]
async fn conflict_during_timer_waits_for_a_new_read_without_closing_the_gate() {
    let mut job = job();
    let (_sender, mut feed) = timed_read(&mut job);
    let gate = feed.gate().clone();
    assert_eq!(job.fetch(1), [0], "price while reading");
    conflict(&mut feed, &mut job, 0);
    assert_eq!(feed.poll(&mut job), Action::Ready, "timer continues");
    let permit = gate.start(None, async {}).await;
    assert!(permit.is_ok(), "no global barrier");
    feed.install(painted());
    let fresh = feed.poll(&mut job);
    assert_eq!(fresh, Action::Background, "new read after 409");
    assert_eq!(job.deferred(), 1, "later conflict stays deferred");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "reconciled");
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready, "still live");
    assert_eq!(job.fetch(2), [0], "reprice once");
}

#[test]
fn reload_supersedes_a_conflict_while_retiring_the_timer() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    let _ = job.fetch(1);
    conflict(&mut feed, &mut job, 0);
    sender.try_send(Update::Reload).expect("hard refresh");
    assert_eq!(feed.poll(&mut job), Action::Wait, "no overlapping GETs");
    assert!(!feed.can_compute(), "no soft work after reload");
    feed.install(painted());
    assert_eq!(feed.poll(&mut job), Action::Refresh, "one hard replacement");
    assert_eq!(feed.sync_detail(), "reload: read", "cannot downgrade");
    assert_eq!(job.on_board(), 0, "obsolete response ignored");
}

#[test]
fn timer_does_not_need_a_replay_queue_for_repeated_edits() {
    let mut job = job();
    let (sender, receiver) = mpsc::channel(UPDATE_BUDGET);
    let mut feed = Feed::new(receiver);
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "live");
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Background, "read");
    for _ in 0..5 {
        for _ in 0..UPDATE_BUDGET {
            sender.try_send(Update::Pixel(TARGET)).expect("edit");
        }
        assert_eq!(feed.poll(&mut job), Action::Ready, "no replay barrier");
    }
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "no overflow reload");
    assert_eq!(job.on_board(), 1, "repeated edit wins");
}

#[test]
fn timer_cannot_apply_past_uninspected_controls() {
    let mut job = job();
    let (sender, receiver) = mpsc::channel(UPDATE_BUDGET + 1);
    let mut feed = Feed::new(receiver);
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "live");
    feed.schedule_timer();
    assert_eq!(feed.poll(&mut job), Action::Background, "read");
    feed.install(painted());
    for _ in 0..UPDATE_BUDGET {
        let other = Pixel { x: 1, ..TARGET };
        sender
            .try_send(Update::Pixel(other))
            .expect("unrelated edit");
    }
    sender.try_send(Update::Reload).expect("queued reload");
    assert_eq!(feed.poll(&mut job), Action::Wait, "inspect controls first");
    assert!(!feed.can_compute(), "unknown control");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "replacement GET");
    assert_eq!(job.on_board(), 0, "never observe the stale snapshot");
}

#[test]
fn timer_read_becomes_mandatory_on_reload_before_http_returns() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    sender.try_send(Update::Reload).expect("reload");
    assert!(!feed.can_compute(), "do not issue past unexamined controls");
    assert_eq!(feed.poll(&mut job), Action::Wait, "retire in-flight read");
    feed.review();
    assert!(!feed.can_compute(), "reload dominates a soft request");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Refresh, "hard replacement");
    assert!(!feed.take_refreshed(), "stale snapshot");
    assert!(!feed.can_compute(), "full recovery required");
    feed.install(blank());
    assert_eq!(feed.sync_detail(), "reload: apply", "recover session");
    assert_eq!(feed.poll(&mut job), Action::Ready, "recovered");
    assert_eq!(job.on_board(), 0, "do not replay pre-reload edits");
    assert!(feed.take_refreshed(), "only the replacement is fresh");
}

fn row_pixels(row: u16) -> impl Iterator<Item = Pixel> {
    (0..256).map(move |column| Pixel {
        x: column,
        y: row,
        ..TARGET
    })
}

fn two_chunks() -> (Job, Board) {
    let pixels: Vec<_> = (0..257).flat_map(row_pixels).collect();
    let board = Board {
        width: 256,
        height: 257,
        rgb: vec![[0; 3]; pixels.len()],
        heat: None,
    };
    let marks = vec![Mark::Open; pixels.len()];
    let saved = Checkpoint {
        board_size: (board.width, board.height),
        pixels,
        ..Checkpoint::default()
    };
    let job = Job::restore(saved, marks, &board).expect("two chunks");
    (job, board)
}

fn timer_chunks(job: &mut Job, mut board: Board) -> (Sender, Feed) {
    let (sender, mut feed) = connected(job);
    feed.install(board.clone());
    assert_eq!(feed.poll(job), Action::Wait, "mandatory first chunk");
    assert_eq!(feed.poll(job), Action::Ready, "live");
    feed.schedule_timer();
    assert_eq!(feed.poll(job), Action::Background, "read");
    *board.rgb.first_mut().expect("first") = TARGET.rgb;
    *board.rgb.get_mut(65_789).expect("untouched neighbor") = TARGET.rgb;
    *board.rgb.last_mut().expect("last") = TARGET.rgb;
    feed.install(board);
    assert_eq!(feed.poll(job), Action::Ready, "first chunk live");
    assert_eq!(job.on_board(), 1, "tail not applied yet");
    assert_eq!(feed.sync_detail(), "timer: apply", "still applying");
    (sender, feed)
}

#[tokio::test]
async fn timer_applies_untouched_neighbors_while_accepting_edits_between_chunks() {
    let (mut job, board) = two_chunks();
    let (sender, mut feed) = timer_chunks(&mut job, board);
    assert!(feed.gate().start(None, async {}).await.is_ok(), "can POST");
    let mut erase = job.pixel(65_791).expect("last");
    erase.rgb = [0; 3];
    sender
        .try_send(Update::Pixel(erase))
        .expect("no-op WS erase");
    let other = job.pixel(65_790).expect("penultimate");
    job.intent_logged(65_790);
    feed.submitted(other);
    job.transition(65_790, Mark::Accepted);
    feed.accepted(&mut job, other);
    assert_eq!(feed.poll(&mut job), Action::Ready, "second chunk live");
    assert_eq!(job.on_board(), 3, "first, neighbor and receipt");
    assert!(!job.skip_matching(65_791), "tail WS erase wins");
    assert_eq!(feed.sync_detail(), "", "finished merging");
}

#[test]
fn conflict_during_timer_apply_does_not_interrupt_its_other_targets() {
    let (mut job, board) = two_chunks();
    let (_sender, mut feed) = timer_chunks(&mut job, board);
    job.intent_logged(65_790);
    conflict(&mut feed, &mut job, 65_791);
    assert_eq!(feed.poll(&mut job), Action::Ready, "timer completes");
    assert_eq!(job.pending(), 1, "unrelated receipt may be outstanding");
    assert_eq!(job.on_board(), 3, "still merged the timer tail");
    assert_eq!(job.deferred(), 1, "late conflict remains quarantined");
    assert!(!feed.take_refreshed(), "not a hard read");
}

#[tokio::test]
async fn reload_revokes_permits_and_drops_the_unapplied_timer_tail() {
    let (mut job, board) = two_chunks();
    let (_sender, mut feed) = timer_chunks(&mut job, board);
    let gate = feed.gate().clone();
    feed.invalidate();
    assert!(gate.start(None, async {}).await.is_err(), "immediate stop");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "new hard GET");
    assert!(!feed.can_compute(), "mandatory resync");
    assert_eq!(job.on_board(), 1, "stale tail not applied");
    assert!(!feed.take_refreshed(), "not a completed refresh");
}

#[test]
fn reload_interrupts_chunked_application_before_stale_targets_are_observed() {
    let (mut job, mut board) = two_chunks();
    let (sender, mut feed) = connected(&mut job);
    feed.install(board.clone());
    assert_eq!(feed.poll(&mut job), Action::Wait, "first chunk");
    assert!(!feed.can_compute(), "initial apply is mandatory");
    assert_eq!(feed.poll(&mut job), Action::Ready, "second chunk");
    feed.invalidate();
    assert_eq!(feed.poll(&mut job), Action::Refresh, "hard refresh");
    *board.rgb.last_mut().expect("final target") = TARGET.rgb;
    feed.install(board);
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    assert_eq!(feed.poll(&mut job), Action::Wait, "first chunk");
    assert!(!feed.can_compute(), "reload blocks stale assignments");
    assert_eq!(job.on_board(), 0, "hold edits until last chunk");
    sender.try_send(Update::Reload).expect("reload");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "replace stale board");
    assert_eq!(job.on_board(), 0, "discard stale tail and edits");
    assert!(!feed.can_compute(), "hard reload");
    assert!(!feed.take_refreshed(), "interrupted application");
}

fn read_with_bursts(job: &mut Job, bursts: usize) -> (Sender, Feed) {
    let (sender, receiver) = mpsc::channel(UPDATE_BUDGET);
    let mut feed = Feed::new(receiver);
    feed.install(blank());
    assert_eq!(feed.poll(job), Action::Ready, "first sync");
    feed.invalidate();
    assert_eq!(feed.poll(job), Action::Refresh, "fresh read");
    for _ in 0..bursts {
        for _ in 0..UPDATE_BUDGET {
            sender.try_send(Update::Pixel(TARGET)).expect("edit");
        }
        assert_eq!(feed.poll(job), Action::Wait, "hold during HTTP");
    }
    (sender, feed)
}

#[test]
fn reload_replay_is_ordered_and_must_finish_before_release() {
    let mut job = job();
    let (sender, mut feed) = read_with_bursts(&mut job, 3);
    assert!(!feed.can_compute(), "hard refresh in progress");
    assert_eq!(job.on_board(), 0, "HTTP precedes edits");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Wait, "bounded replay");
    assert!(!feed.can_compute(), "hold during replay");
    assert_eq!(feed.sync_detail(), "reload: replay", "retain the trigger");
    assert!(!feed.take_refreshed(), "no release mid-replay");
    assert_eq!(job.on_board(), 1, "buffered edits follow older board");
    sender
        .try_send(Update::Pixel(Pixel::default()))
        .expect("newer edit");
    assert_eq!(feed.poll(&mut job), Action::Ready, "caught up");
    assert_eq!(job.on_board(), 0, "last edit wins across batches");
    assert!(feed.take_refreshed(), "fully applied");
}

#[test]
fn replay_overflow_replaces_the_snapshot_instead_of_losing_edits() {
    let mut job = job();
    let (_sender, mut feed) = read_with_bursts(&mut job, 5);
    assert!(!feed.can_compute(), "cannot trust an overflowing buffer");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Refresh, "hard replacement");
    assert!(!feed.take_refreshed(), "do not trust an incomplete replay");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "fresh replacement");
    assert_eq!(job.on_board(), 0, "earlier edits superseded");
}

#[test]
fn stream_loss_stops_soft_work_even_before_the_next_poll() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    drop(sender);
    assert!(!feed.can_compute(), "closed stream");
    assert_eq!(feed.poll(&mut job), Action::Disconnected, "lost WS");
}

#[tokio::test]
async fn close_before_release_revokes_publication_and_the_snapshot() {
    let mut job = job();
    let (sender, mut feed) = live(&mut job);
    let gate = feed.gate().clone();
    let _ = job.fetch(1);
    conflict(&mut feed, &mut job, 0);
    assert_eq!(feed.poll(&mut job), Action::Background, "new check");
    feed.install(painted());
    assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
    let _ = job.changes();
    drop(sender);
    let closed = feed.confirm_ready(&mut job);
    assert_eq!(closed, Action::Disconnected, "closed WS");
    assert_eq!(job.deferred(), 1, "no release on rejected snapshot");
    assert!(
        job.changes().is_empty(),
        "no durable match from a rejected snapshot"
    );
    assert!(!feed.take_refreshed(), "do not release deferred targets");
    assert!(gate.start(None, async {}).await.is_err(), "no first poll");
}

#[test]
fn lost_receipt_does_not_become_a_durable_match_after_stream_close() {
    let mut job = job();
    let (sender, mut feed) = live(&mut job);
    let _ = job.fetch(1);
    job.intent_logged(0);
    job.defer_intent(0);
    feed.uncertain(0);
    feed.age_checks();
    assert_eq!(feed.poll(&mut job), Action::Background, "check");
    feed.install(painted());
    assert_eq!(feed.poll(&mut job), Action::Ready, "merged");
    drop(sender);
    let closed = feed.confirm_ready(&mut job);
    assert_eq!(closed, Action::Disconnected, "WS rejected");
    assert!(job.changes().is_empty(), "keep the durable intent");
    assert_eq!(feed.unknown(), 1, "quarantine retained");
}

#[test]
fn a_large_group_releases_in_chunks_without_releasing_later_replies() {
    let (mut job, board) = two_chunks();
    let (_sender, mut feed) = connected(&mut job);
    feed.install(board.clone());
    assert_eq!(feed.poll(&mut job), Action::Wait, "first chunk");
    assert_eq!(feed.poll(&mut job), Action::Ready, "initial");
    for index in 0..1025 {
        conflict(&mut feed, &mut job, index);
    }
    assert_eq!(feed.poll(&mut job), Action::Background, "large group");
    conflict(&mut feed, &mut job, 1025);
    feed.install(board);
    assert_eq!(feed.poll(&mut job), Action::Ready, "read merged");
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready, "first chunk");
    assert_eq!(job.deferred(), 2, "one covered and one late");
    assert_eq!(feed.poll(&mut job), Action::Ready, "no new GET");
    assert_eq!(feed.confirm_ready(&mut job), Action::Ready, "last chunk");
    assert_eq!(job.deferred(), 1, "late reply not covered");
}

#[test]
fn obsolete_config_does_not_require_an_obsolete_rgb() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    sender.try_send(Update::Reload).expect("new board");
    assert_eq!(feed.poll(&mut job), Action::Wait, "retire old config");
    assert!(feed.discard_config(), "don't read obsolete RGB");
    assert_eq!(
        feed.poll(&mut job),
        Action::Refresh,
        "replacement immediately"
    );
    assert!(!feed.discard_config(), "keep new configuration");
}

#[test]
fn terminal_events_stop_soft_work() {
    let wait = Duration::from_secs(5);
    for (event, expected) in [
        (Update::Forbidden, Action::Forbidden),
        (Update::Limited(wait), Action::Limited(wait)),
    ] {
        let mut job = job();
        let (sender, mut feed) = timed_read(&mut job);
        sender.try_send(event).expect("terminal event");
        assert_eq!(feed.poll(&mut job), expected, "respect terminal reason");
        feed.install(blank());
        feed.review();
        assert!(!feed.can_compute(), "no stale work after disconnect");
        assert_ne!(feed.poll(&mut job), Action::Ready, "terminal session");
        assert!(!feed.take_refreshed(), "no release after disconnect");
    }
}
