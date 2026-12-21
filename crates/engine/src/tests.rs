use crate::{Job, Solution};
use model::{BatchKey, Board, Challenge, Outcome, Pixel, Work};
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

fn candidate(job: &mut Job, node: &str, answer: Outcome) -> Option<Solution> {
    let mut found = None;
    let accepted = job.resolve_batch(node, &[answer], |solution| found = Some(solution));
    assert_eq!(accepted, found.is_some(), "single candidate batch");
    found
}

#[test]
fn old_session_and_duplicate_lose_lease() {
    let (mut job, mut outcome) = active_lease();
    job.revoke("one");
    let second = job.assign("two", 1).pop().expect("reissued lease");
    assert!(
        candidate(&mut job, "one", outcome).is_none(),
        "old work superseded"
    );
    outcome.id = second.id;
    outcome.nonce = Some(second.start);
    assert!(
        candidate(&mut job, "two", outcome).is_some(),
        "new result accepted"
    );
    assert!(
        candidate(&mut job, "two", outcome).is_none(),
        "duplicate ignored"
    );
}

fn active_lease() -> (Job, Outcome) {
    let mut job =
        Job::restore(checkpoint(), vec![Mark::Open; 2], &board()).expect("valid open checkpoint");
    assert_eq!(job.fetch(1), vec![0], "first pixel needs a lease");
    job.offer(0, CHALLENGE);
    let work = job.assign("one", 1).pop().expect("active lease");
    (job, answer_for(work))
}

fn answer_for(work: Work) -> Outcome {
    Outcome {
        generation: work.generation,
        id: work.id,
        nonce: Some(work.start),
        hashes: 1,
    }
}

#[test]
fn stale_reply_keeps_current_lease() {
    let (mut job, reply) = active_lease();
    let mut stale = reply;
    stale.generation = !reply.generation;
    let mut unknown = reply;
    unknown.id = !reply.id;
    assert!(candidate(&mut job, "one", stale).is_none(), "stale pass");
    assert!(candidate(&mut job, "one", unknown).is_none(), "unknown");
    assert!(candidate(&mut job, "two", reply).is_none(), "wrong owner");
    assert_eq!(job.leased(), 1, "lease remains active");
    assert!(
        candidate(&mut job, "one", reply).is_some(),
        "current reply valid"
    );
    assert_eq!(job.leased(), 0, "lease consumed");
}

fn sibling_leases() -> (Job, Work, Work) {
    let mut canvas = board();
    canvas.rgb.fill([0; 3]);
    let mut job = Job::restore(checkpoint(), vec![Mark::Open; 2], &canvas).expect("job");
    for target in job.fetch(2) {
        job.offer(target, CHALLENGE);
    }
    let first = job.assign("one", 1)[0];
    let second = job.assign("one", 1)[0];
    let _ = job.changes();
    (job, first, second)
}

#[test]
fn only_a_current_decline_spends_the_revocation_budget() {
    let (mut job, first, _) = sibling_leases();
    let key = BatchKey::from(&first);
    let mut stale = key;
    stale.generation = !key.generation;
    job.revoke_batch("two", key);
    job.revoke_batch("one", stale);
    assert_eq!(job.leased(), 2, "wrong owner or generation ignored");
    job.revoke_batch("one", key);
    job.revoke_batch("one", key);
    assert_eq!(job.leased(), 1, "only the first batch returned");
    let charged = Mark::Budget {
        slices: 1,
        conflicts: 0,
        revoked: 1,
    };
    assert_eq!(job.changes(), vec![(0, charged)], "one charge");
}

#[test]
fn rejecting_one_batch_preserves_sibling_and_replacement() {
    let (mut job, first, second) = sibling_leases();
    let key = BatchKey::from(&first);
    job.revoke_batch("one", key);
    let replay = job.assign("one", 1)[0];
    assert_eq!(replay.pixel, first.pixel, "the failed pixel is reissued");
    assert_ne!(replay.id, first.id, "stale responses will not match");
    job.revoke_batch("one", key);
    let answer = answer_for(second);
    assert!(
        candidate(&mut job, "one", answer).is_some(),
        "sibling still eligible"
    );
    assert_eq!(job.leased(), 1, "replacement not released by stale failure");
}

#[test]
fn logged_intent_skips_duplicate_journal_and_tracks_pending_receipt() {
    let (mut job, reply) = active_lease();
    let proof = candidate(&mut job, "one", reply).expect("candidate");
    let _ = job.changes();
    job.intent_logged(proof.index);
    assert_eq!(job.pending(), 1, "pending receipt");
    assert_eq!(job.dirty(), 0, "intent is already durable");
    job.transition(proof.index, Mark::Accepted);
    assert_eq!(job.pending(), 0, "receipt accounted for");
    assert_eq!(job.dirty(), 1, "one receipt to write");
    assert_eq!(
        job.changes(),
        vec![(0, Mark::Accepted)],
        "no duplicate intent"
    );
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
        assert!(candidate(&mut job, "one", reply).is_some(), "valid lease");
        job.transition(0, Mark::Pending);
        job.conflict(0);
        job = resume(job);
        reply = next_lease(&mut job);
    }
    assert!(candidate(&mut job, "one", reply).is_some(), "last attempt");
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
        assert!(candidate(&mut job, "one", reply).is_some(), "valid lease");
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
    assert!(
        job.resolve_batch("worker", &[reply], |_| panic!("unexpected candidate")),
        "a full, unsuccessful search spends the slice"
    );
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
