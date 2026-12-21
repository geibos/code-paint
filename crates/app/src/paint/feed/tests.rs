use super::{Action, Feed, State, UPDATE_BUDGET};
use canvas::Update;
use core::time::Duration;
use engine::Job;
use model::{Board, Pixel};
use storage::{Checkpoint, Mark};
use tokio::sync::mpsc;

const TARGET: Pixel = Pixel {
    x: 0,
    y: 0,
    rgb: [7; 3],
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
    feed.request_refresh();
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

    feed.request_refresh();
    assert_eq!(feed.poll(&mut job), Action::Refresh, "next read");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "another snapshot");
    assert_eq!(feed.poll(&mut job), Action::Ready, "another tick");
    assert!(!feed.take_refreshed(), "do not release newer conflicts");
}

#[test]
fn conflict_refresh_drains_writes_and_keeps_priced_work_available() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    job.transition(0, Mark::Pending);
    feed.request_refresh();
    assert!(!feed.take_refreshed(), "old sync superseded");
    assert!(feed.can_compute(), "prior session is still valid");
    assert_eq!(feed.sync_detail(), "409: drain", "await receipts");
    assert_eq!(feed.poll(&mut job), Action::Wait, "outstanding writes");
    job.conflict(0);
    assert_eq!(feed.poll(&mut job), Action::Refresh, "new quote barrier");
    assert!(feed.can_compute(), "allow priced work during HTTP");
    assert_eq!(feed.sync_detail(), "409: read", "one group read");
    feed.request_refresh();
    assert_eq!(feed.poll(&mut job), Action::Wait, "coalesce conflicts");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "reconciled");
    assert_eq!(feed.poll(&mut job), Action::Ready, "no duplicate refresh");
}

#[tokio::test]
async fn soft_refresh_revokes_old_publication_permits() {
    let mut job = job();
    let (_sender, mut feed) = live(&mut job);
    let old = feed.gate().clone();
    feed.request_refresh();
    assert!(old.start(None, async {}).await.is_err(), "suspend at once");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "read");
    feed.install(blank());
    assert!(feed.can_compute(), "applying soft snapshot");
    assert!(!feed.take_refreshed(), "still applying");
    assert!(feed.gate().start(None, async {}).await.is_err(), "no POST");
    assert_eq!(feed.poll(&mut job), Action::Ready, "reconciled");
    assert!(feed.take_refreshed(), "release deferred points");
    assert!(feed.gate().start(None, async {}).await.is_ok(), "new gate");
    assert!(old.start(None, async {}).await.is_err(), "old gate retired");
}

fn timed_read(job: &mut Job) -> (Sender, Feed) {
    let (sender, mut feed) = live(job);
    let State::Live(started) = &mut feed.state else {
        panic!("expected live session");
    };
    *started = started.checked_sub(Duration::from_secs(30)).expect("timer");
    assert_eq!(feed.poll(job), Action::Refresh, "periodic snapshot");
    assert!(feed.can_compute(), "timer does not stop priced work");
    assert_eq!(feed.sync_detail(), "timer: read", "periodic read");
    (sender, feed)
}

#[test]
fn timer_read_becomes_mandatory_on_reload_before_http_returns() {
    let mut job = job();
    let (sender, mut feed) = timed_read(&mut job);
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    sender.try_send(Update::Reload).expect("reload");
    assert!(!feed.can_compute(), "do not issue past unexamined controls");
    assert_eq!(feed.poll(&mut job), Action::Wait, "retire in-flight read");
    feed.request_refresh();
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

#[test]
fn reload_interrupts_chunked_application_before_stale_targets_are_observed() {
    let (mut job, mut board) = two_chunks();
    let (sender, mut feed) = connected(&mut job);
    feed.install(board.clone());
    assert_eq!(feed.poll(&mut job), Action::Wait, "first chunk");
    assert!(!feed.can_compute(), "initial apply is mandatory");
    assert_eq!(feed.poll(&mut job), Action::Ready, "second chunk");
    feed.request_refresh();
    assert_eq!(feed.poll(&mut job), Action::Refresh, "soft refresh");
    *board.rgb.last_mut().expect("final target") = TARGET.rgb;
    feed.install(board);
    sender.try_send(Update::Pixel(TARGET)).expect("edit");
    assert_eq!(feed.poll(&mut job), Action::Wait, "first chunk");
    assert!(feed.can_compute(), "compute throughout application");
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
    feed.request_refresh();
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
fn soft_replay_is_ordered_and_must_finish_before_release() {
    let mut job = job();
    let (sender, mut feed) = read_with_bursts(&mut job, 3);
    assert!(feed.can_compute(), "inspected all notifications");
    assert_eq!(job.on_board(), 0, "HTTP precedes edits");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Wait, "bounded replay");
    assert!(feed.can_compute(), "continue during replay");
    assert_eq!(feed.sync_detail(), "409: replay", "retain the trigger");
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
    drop(sender);
    assert_eq!(feed.confirm_ready(), Action::Disconnected, "closed WS");
    assert!(!feed.take_refreshed(), "do not release deferred targets");
    assert!(gate.start(None, async {}).await.is_err(), "no first poll");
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
        feed.request_refresh();
        assert!(!feed.can_compute(), "no stale work after disconnect");
        assert_ne!(feed.poll(&mut job), Action::Ready, "terminal session");
        assert!(!feed.take_refreshed(), "no release after disconnect");
    }
}
