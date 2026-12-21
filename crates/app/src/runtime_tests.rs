use super::Runtime;
use model::{Challenge, Phase, Pixel, Request, Work};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use storage::{Checkpoint, Mark, Store};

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

#[tokio::test]
async fn failed_batch_leaves_worker_available() {
    let store = Store::open(Path::new(":memory:")).expect("database");
    let mut app = Runtime::isolated(store).expect("runtime");
    app.view.coordinator = false;
    app.view.phase = Phase::Running;
    app.local_node.profile.threads = 1;
    app.remote_active = true;
    let until = Instant::now()
        .checked_add(Duration::from_secs(5))
        .expect("lease");
    let _ = app.deadlines.insert(app.local_node.id.clone(), until);
    app.executor
        .dispatch(&app.local_node.profile, vec![broken_range()], until);
    let report = app.executor.events.recv().await.expect("compute result");
    app.completed(report).expect("one task cannot end a worker");
    assert_eq!(app.view.phase, Phase::Idle, "ready for the next assignment");
    assert_eq!(app.view.errors, 1, "operator sees compute failure");
    assert!(app.deadlines.is_empty(), "no stale reservation");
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
