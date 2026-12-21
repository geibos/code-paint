use super::Runtime;
use model::{Challenge, Node, Phase, Pixel, Request, WaitReason, Work};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use storage::{Checkpoint, Mark, Store};
use tokio::time::timeout;

#[test]
fn idle_runtime_does_not_poll_the_fast_timer() {
    let store = Store::open(Path::new(":memory:")).expect("database");
    let mut app = Runtime::isolated(store).expect("runtime");
    assert!(!app.needs_tick(), "no high-rate polling without work");
    app.view.phase = Phase::Running;
    assert!(
        app.needs_tick(),
        "active job needs lease and feed maintenance"
    );
    app.view.phase = Phase::Paused;
    assert!(!app.needs_tick(), "manual pause can sleep");
    app.pause_until = Some(Instant::now());
    assert!(app.needs_tick(), "backoff expiry must wake the job");
}

#[test]
fn heartbeat_samples_are_not_repeated_by_later_stats() {
    let mut app = connected_worker();
    app.view.coordinator = true;
    app.view.phase = Phase::Running;
    let mut peer = app.view.nodes.last().expect("remote").clone();
    peer.rtt_ms = 100.0;
    app.network(cluster::Event::Stats(peer)).expect("stats");
    let pong = |rtt| cluster::Event::Heartbeat {
        node: "coordinator".into(),
        rtt,
    };
    app.timed_network((pong(Duration::from_millis(7)), Duration::from_millis(20)))
        .expect("heartbeat");
    app.view.phase = Phase::Finished;
    let late = Duration::from_secs(1);
    app.timed_network((pong(late), late))
        .expect("late heartbeat");
    app.refresh_metrics();
    assert_eq!(app.view.diagnostics.lan_events, 1, "one delivery");
    assert!((app.view.lan_ms[2] - 7.0).abs() < 0.1, "new Pong only");
}

fn broken_range() -> Work {
    Work {
        generation: 1,
        id: 2,
        pixel: Pixel::default(),
        challenge: Challenge {
            epoch: [7; 16],
            bits: 3,
            kib: 64,
        },
        start: u64::MAX,
        attempts: 10,
    }
}

fn connected_worker() -> Runtime {
    let store = Store::open(Path::new(":memory:")).expect("database");
    let mut app = Runtime::isolated(store).expect("runtime");
    app.view.coordinator = false;
    app.view.phase = Phase::Idle;
    app.local_node.profile.threads = 1;
    app.local_node.capacity = 4;
    app.network(cluster::Event::Online(Node {
        id: "coordinator".into(),
        connected: true,
        ..Node::default()
    }))
    .expect("connect coordinator");
    app
}

#[tokio::test]
async fn failed_batch_leaves_worker_available() {
    let mut app = connected_worker();
    let until = Instant::now()
        .checked_add(Duration::from_secs(5))
        .expect("lease");
    app.network(cluster::Event::Assigned {
        items: vec![broken_range()],
        until,
    })
    .expect("accept work");
    let report = timeout(Duration::from_secs(2), app.executor.events.recv())
        .await
        .expect("compute deadline")
        .expect("compute result");
    app.completed(report).expect("one task cannot end a worker");
    assert_eq!(app.view.phase, Phase::Running, "job remains active");
    assert!(!app.local_node.busy, "ready for the next assignment");
    assert_eq!(app.local_node.inflight, 0, "release failed batch");
    assert_eq!(app.view.errors, 1, "operator sees compute failure");
    assert!(app.deadlines.is_empty(), "no stale reservation");
}

#[tokio::test]
async fn waiting_worker_stays_in_the_job_without_polling() {
    let mut app = connected_worker();
    let mut peer = app
        .view
        .nodes
        .iter()
        .find(|peer| peer.id == "coordinator")
        .expect("coordinator")
        .clone();
    peer.job_active = true;
    app.network(cluster::Event::Stats(peer.clone()))
        .expect("active");
    assert_eq!(app.view.phase, Phase::Running, "coordinator has work");
    assert!(!app.local_node.busy, "nothing executing yet");
    assert!(!app.needs_tick(), "waiting for assignment is event driven");
    peer.job_active = false;
    app.network(cluster::Event::Stats(peer)).expect("paused");
    assert_eq!(app.view.phase, Phase::Idle, "no active job after pause");
}

#[test]
fn worker_shows_the_coordinators_constraint_only_during_an_active_pass() {
    let mut app = connected_worker();
    app.network(cluster::Event::Stats(Node {
        id: "coordinator".into(),
        job_active: true,
        wait_reason: WaitReason::Publish,
        ..Node::default()
    }))
    .expect("active");
    app.refresh_queues();
    assert_eq!(
        app.local_node.wait_reason,
        WaitReason::Publish,
        "real cause"
    );
    assert_eq!(app.view.queues.publish.limit, 0, "no invented occupancy");
    app.network(cluster::Event::Offline("coordinator".into()))
        .expect("disconnect");
    app.refresh_queues();
    assert_eq!(app.local_node.wait_reason, WaitReason::Unknown, "not stale");
}

#[tokio::test]
async fn recalibration_withdraws_capacity_until_the_executor_is_available() {
    let mut app = connected_worker();
    app.calibrate(None).expect("recalibrate");
    assert_eq!(
        app.local_node.capacity, 0,
        "decline new work before enqueue"
    );
    app.cancel_leases();
    let done = timeout(Duration::from_secs(5), app.executor.events.recv())
        .await
        .expect("calibration deadline")
        .expect("calibration");
    app.completed(done).expect("calibrated profile");
    assert!(app.local_node.capacity > 0, "restore capacity");
    assert!(!app.local_node.busy, "calibration is not an active lease");
}

#[tokio::test]
async fn calibration_preserves_an_active_pass_even_without_an_assignment() {
    let mut app = connected_worker();
    app.calibrate(None).expect("calibration");
    app.network(cluster::Event::Stats(Node {
        id: "coordinator".into(),
        job_active: true,
        ..Node::default()
    }))
    .expect("active pass");
    let done = timeout(Duration::from_secs(5), app.executor.events.recv())
        .await
        .expect("deadline")
        .expect("profile");
    app.completed(done).expect("calibrated");
    assert_eq!(app.view.phase, Phase::Running, "keep sleep protection");
    assert!(!app.local_node.busy, "no fabricated assignment");
}

fn saved_portrait() -> Checkpoint {
    let request = Request {
        path: "portrait.png".into(),
        position: Some((2, 4)),
        ..Request::default()
    };
    Checkpoint {
        request,
        author: "pilot".into(),
        endpoint: "http://localhost:8000".into(),
        size: (2, 1),
        pixels: vec![Pixel::default(); 2],
        ..Checkpoint::default()
    }
}

fn saved_session() -> Store {
    let mut store = Store::open(Path::new(":memory:")).expect("database");
    store
        .replace(&saved_portrait(), false)
        .expect("save target");
    store
        .record(&[(0, Mark::Accepted), (1, Mark::Pending)])
        .expect("save intent");
    store
}

#[test]
fn saved_target_is_identifiable_before_discard() {
    let app = Runtime::isolated(saved_session()).expect("restart");
    assert_eq!(
        app.view.saved_destination, "Live · http://localhost:8000",
        "discard refers to the stored target, even when opened offline"
    );
    assert!(
        app.view.job.contains("portrait.png") && app.view.job.contains("pilot"),
        "identify saved target and artist"
    );
    assert_eq!(
        (app.view.total, app.view.passed, app.view.unresolved),
        (2, 1, 1),
        "pending is not a receipt"
    );
}
