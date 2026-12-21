use crate::Job;
use model::{Board, Challenge, Outcome, Pixel};
use storage::{Checkpoint, Mark};

fn board() -> Board {
    Board {
        width: 2,
        height: 1,
        rgb: vec![[0; 3], [9; 3]],
        heat: None,
    }
}
fn checkpoint() -> Checkpoint {
    Checkpoint {
        board_size: (2, 1),
        pixels: vec![
            Pixel {
                rgb: [9; 3],
                ..Pixel::default()
            },
            Pixel {
                x: 1,
                rgb: [9; 3],
                ..Pixel::default()
            },
        ],
        ..Checkpoint::default()
    }
}

const CHALLENGE: Challenge = Challenge {
    epoch: [7; 16],
    bits: 8,
    kib: 1024,
};

#[test]
fn ambiguous_write_does_not_repeat() {
    let mut job = Job::restore(checkpoint(), vec![Mark::Pending, Mark::Pending], &board())
        .expect("valid pending checkpoint");
    assert!(
        job.fetch(2).is_empty(),
        "restore cannot submit unknown writes"
    );
    assert_eq!(job.unresolved(), 1, "only mismatch requires an operator");
    assert_eq!(
        job.changes(),
        vec![(0, Mark::Unresolved), (1, Mark::Matched)],
        "reconciliation journals both changed marks"
    );
    assert_eq!(
        job.accepted(),
        0,
        "matching after a crash is not a server receipt"
    );
    job.retry();
    assert_eq!(job.fetch(2), vec![0], "retry excludes matching target");
}

#[test]
fn cost_limit_keeps_the_expensive_tail_unleased_and_uncharged() {
    let mut canvas = board();
    canvas.rgb.fill([0; 3]);
    let mut job = Job::restore(checkpoint(), vec![Mark::Open; 2], &canvas).expect("open targets");
    let _ = job.fetch(2);
    job.offer(0, CHALLENGE);
    let mut heavy = CHALLENGE;
    heavy.kib = 4_096;
    job.offer(1, heavy);
    // Each slice fits by itself, but not both together.
    let batch = job.assign_within("worker", 64, 256 * 4_096);
    assert_eq!(batch.len(), 1, "stop at the cumulative cost bound");
    assert_eq!(job.available(), 1, "tail available to another worker");
    assert_eq!(job.changes().len(), 1, "no speculative charge for the tail");
    let tail = job.assign_within("slow", 64, 1);
    assert_eq!(
        tail.first().expect("costly slice").pixel.x,
        1,
        "tail progress"
    );
}

#[test]
fn old_session_and_duplicate_lose_lease() {
    let mut job =
        Job::restore(checkpoint(), vec![Mark::Open; 2], &board()).expect("valid open checkpoint");
    assert_eq!(job.fetch(2), vec![0], "matching pixel already done");
    job.offer(0, CHALLENGE);
    let first = job.assign("one", 1).pop().expect("first lease");
    job.revoke("one");
    let second = job.assign("two", 1).pop().expect("reissued lease");
    let mut outcome = Outcome {
        generation: first.generation,
        id: first.id,
        nonce: Some(first.start),
        hashes: 1,
    };
    assert!(job.resolve("one", outcome).is_none(), "old work superseded");
    outcome.id = second.id;
    outcome.nonce = Some(second.start);
    assert!(job.resolve("two", outcome).is_some(), "new result accepted");
    assert!(job.resolve("two", outcome).is_none(), "duplicate ignored");
}

fn active_lease() -> (Job, Outcome) {
    let mut job =
        Job::restore(checkpoint(), vec![Mark::Open; 2], &board()).expect("valid open checkpoint");
    assert_eq!(job.fetch(1), vec![0], "first pixel needs a lease");
    job.offer(0, CHALLENGE);
    let work = job.assign("one", 1).pop().expect("active lease");
    let reply = Outcome {
        generation: work.generation,
        id: work.id,
        nonce: Some(work.start),
        hashes: 1,
    };
    (job, reply)
}

#[test]
fn stale_reply_keeps_current_lease() {
    let (mut job, reply) = active_lease();
    let stale = Outcome {
        generation: !reply.generation,
        ..reply
    };
    let unknown = Outcome {
        id: !reply.id,
        ..reply
    };
    assert!(!job.owns("one", &stale), "wrong generation");
    assert!(!job.owns("one", &unknown), "unknown lease");
    assert!(!job.owns("two", &reply), "wrong owner");
    assert!(job.resolve("one", stale).is_none(), "stale reply rejected");
    assert!(job.owns("one", &reply), "lease remains active");
    assert!(job.resolve("one", reply).is_some(), "current reply valid");
    assert!(!job.owns("one", &reply), "lease consumed");
}

#[test]
fn another_artist_does_not_reopen_passed_pixel() {
    let mut job = Job::restore(checkpoint(), vec![Mark::Accepted, Mark::Matched], &board())
        .expect("valid completed checkpoint");
    assert!(
        job.changes().is_empty(),
        "unchanged marks need no journal writes"
    );
    job.observe(Pixel {
        x: 1,
        ..Pixel::default()
    });
    assert_eq!(job.on_board(), 0, "live count follows edits");
    assert!(job.fetch(2).is_empty(), "MVP does not maintain the image");
}

#[test]
fn outside_updates_do_not_wrap_to_next_placement_row() {
    let mut canvas = board();
    canvas.width = 3;
    canvas.height = 3;
    canvas.rgb = vec![[9; 3]; 9];
    let mut saved = checkpoint();
    saved.board_size = (3, 3);
    saved.pixels[0].x = 1;
    saved.pixels[0].y = 1;
    saved.pixels[1].y = 2;
    let mut job = Job::restore(saved, vec![Mark::Open; 2], &canvas).expect("vertical strip");
    let update = |x_coord, y_coord| Pixel {
        x: x_coord,
        y: y_coord,
        rgb: [0; 3],
    };
    job.observe(update(2, 1));
    assert_eq!(job.on_board(), 2, "adjacent update is outside the strip");
    job.observe(update(1, 2));
    assert_eq!(job.on_board(), 1, "update inside the strip counted");
}

fn resume(mut job: Job) -> Job {
    let mut marks = vec![Mark::Open, Mark::Matched];
    for (index, mark) in job.changes() {
        marks[index] = mark;
    }
    Job::restore(checkpoint(), marks, &board()).expect("valid journal")
}

fn next_lease(job: &mut Job) -> Outcome {
    assert_eq!(job.fetch(1), vec![0], "only missing pixel is repriced");
    job.offer(0, CHALLENGE);
    let work = job.assign("one", 1).pop().expect("new lease");
    Outcome {
        generation: work.generation,
        id: work.id,
        nonce: Some(work.start),
        hashes: 1,
    }
}

#[test]
fn revoked_leases_stop_after_repeated_disconnects() {
    let (mut job, _) = active_lease();
    for _ in 0..2 {
        assert_eq!(job.leased(), 1, "dispatch occupies one slot");
        job.revoke("one");
        assert_eq!(job.leased(), 0, "revoke frees the slot");
        job = resume(job);
        let _ = next_lease(&mut job);
    }
    job.revoke("one");
    assert_eq!(job.unresolved(), 1, "revocation limit survives restarts");
    assert_eq!(job.available(), 0, "expired work no longer reissued");
    job.retry();
    let _ = next_lease(&mut job);
    job.revoke("one");
    assert_eq!(job.available(), 1, "manual retry resets revocations");
}

#[test]
fn conflicts_survive_recovery() {
    let (mut job, mut reply) = active_lease();
    for _ in 0..2 {
        assert!(job.resolve("one", reply).is_some(), "valid lease");
        job.transition(0, Mark::Pending);
        job.conflict(0);
        job = resume(job);
        reply = next_lease(&mut job);
    }
    assert!(job.resolve("one", reply).is_some(), "last attempt");
    job.transition(0, Mark::Pending);
    job.conflict(0);
    assert!(job.complete(), "last conflict ends automatic retries");
    assert_eq!(job.unresolved(), 1, "conflict budget exhausted");
}

#[test]
fn interrupted_assignment_and_rate_limits_spend_slices() {
    let (mut job, _) = active_lease();
    for _ in 0..3 {
        job = resume(job);
        let reply = next_lease(&mut job);
        assert!(job.resolve("one", reply).is_some(), "valid lease");
        job.transition(0, Mark::Pending);
        job.transition(0, Mark::Open);
    }
    job = resume(job);
    assert_eq!(job.unresolved(), 1, "fourth dispatch used final slice");
    assert!(job.fetch(1).is_empty(), "no fifth dispatch");
}

fn exhaust_slice(job: &mut Job) {
    let work = job.assign("worker", 1).pop().expect("remaining slice");
    let reply = Outcome {
        generation: work.generation,
        id: work.id,
        nonce: None,
        hashes: work.attempts,
    };
    assert!(job.resolve("worker", reply).is_none(), "no candidate found");
}

#[test]
fn exhausted_work_waits_for_manual_retry() {
    let mut job =
        Job::restore(checkpoint(), vec![Mark::Open; 2], &board()).expect("valid open checkpoint");
    for _ in 0..2 {
        assert_eq!(job.fetch(2), vec![0], "only missing target is priced");
        job.offer(0, CHALLENGE);
        for _ in 0..4 {
            exhaust_slice(&mut job);
        }
        assert!(job.complete(), "exhaustion completes the pass");
        assert_eq!(job.unresolved(), 1, "target remains retryable");
        assert_eq!(job.available(), 0, "no additional automatic work");
        job.retry();
    }
}
