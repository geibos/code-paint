use super::{Action, Feed};
use canvas::Update;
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
    assert_eq!(
        feed.poll(job),
        Action::Wait,
        "do not read before WS handshake"
    );
    sender.try_send(Update::Connected).expect("handshake");
    assert_eq!(feed.poll(job), Action::Refresh, "read after subscribing");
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
fn conflict_waits_for_outstanding_writes_before_refresh() {
    let (sender, mut feed) = subscription();
    let mut job = job();
    sender.try_send(Update::Connected).expect("handshake");
    assert_eq!(feed.poll(&mut job), Action::Refresh, "initial read");
    feed.install(blank());
    assert_eq!(feed.poll(&mut job), Action::Ready, "initial sync");
    feed.invalidate();
    job.transition(0, Mark::Pending);
    assert_eq!(
        feed.poll(&mut job),
        Action::Wait,
        "in-flight writes can change the snapshot"
    );
    job.conflict(0);
    assert_eq!(
        feed.poll(&mut job),
        Action::Refresh,
        "refresh before repricing"
    );
}
