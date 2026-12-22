use crate::{Job, Solution};
use anyhow::{Result, ensure};
use model::{BatchKey, Board, Challenge, Outcome, Pixel, Snapshot, Work};
use storage::{Checkpoint, Mark};

mod campaign;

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
fn pricing_budget_also_limits_matches_waiting_for_the_journal() -> Result<()> {
    let mut canvas = board();
    canvas.rgb.fill([0; 3]);
    let mut job = Job::restore(checkpoint(), vec![Mark::Open; 2], &canvas)?;
    for pixel in checkpoint().pixels {
        job.observe(pixel);
    }
    ensure!(job.fetch(1).is_empty(), "matched point needs no GET");
    ensure!(job.changes() == [(0, Mark::Matched)], "only one free slot");
    ensure!(
        !job.complete(),
        "deferred match must survive a full journal"
    );
    ensure!(job.fetch(1).is_empty(), "second match needs no GET");
    ensure!(job.changes() == [(1, Mark::Matched)], "next flush");
    ensure!(job.complete(), "no stranded points");
    Ok(())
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
fn undelivered_offers_refund_even_an_already_flushed_charge() {
    let (mut job, first, second) = sibling_leases();
    let mut key = BatchKey::from(&first);
    for _ in 0..6 {
        job.undelivered("one", key);
        assert_eq!(job.changes(), [(0, Mark::Open)], "compensate the journal");
        assert_eq!(job.unresolved(), 0, "no attempt reached the worker");
        let retry = job.assign("one", 1)[0];
        assert_eq!(retry.start, first.start, "preserve the search range");
        assert_ne!(retry.id, key.first, "new offer, new identity");
        key = BatchKey::from(&retry);
        let _charge = job.changes();
    }
    let proof = candidate(&mut job, "one", answer_for(second));
    assert!(proof.is_some(), "sibling still succeeds");
}

#[test]
fn only_a_current_undelivered_offer_is_refunded_once() {
    let (mut job, first, _) = sibling_leases();
    let key = BatchKey::from(&first);
    let stale = BatchKey {
        generation: !key.generation,
        ..key
    };
    job.undelivered("two", key);
    job.undelivered("one", stale);
    assert_eq!(job.leased(), 2, "no cross-session or cross-owner effects");
    job.undelivered("one", key);
    job.undelivered("one", key);
    assert_eq!(job.leased(), 1, "sibling stays leased");
    assert_eq!(job.available(), 1, "no duplicate return");
    assert_eq!(job.changes(), [(0, Mark::Open)], "one refund");
}

#[test]
fn undelivered_offers_do_not_reset_real_declines() {
    let (mut job, first, _) = sibling_leases();
    job.revoke_batch("one", (&first).into());
    for _ in 0..2 {
        let failed = job.assign("one", 1)[0];
        job.undelivered("one", (&failed).into());
        assert_eq!(job.available(), 1, "undelivered, not exhausted");
        let declined = job.assign("one", 1)[0];
        job.revoke_batch("one", (&declined).into());
    }
    assert_eq!(job.unresolved(), 1, "third actual decline is terminal");
    assert_eq!(job.leased(), 1, "other batch unaffected");
}

#[test]
fn an_undelivered_batch_respects_new_matches_and_durable_marks() {
    let (mut job, first, second) = sibling_leases();
    job.observe(first.pixel);
    job.transition(1, Mark::Accepted);
    job.undelivered("one", (&first).into());
    job.undelivered("one", (&second).into());
    assert_eq!(job.accepted(), 1, "receipt cannot be reopened");
    assert_eq!(job.available(), 0, "no need to recompute either pixel");
    assert_eq!(
        job.changes(),
        [(1, Mark::Accepted), (0, Mark::Matched)],
        "terminal marks kept"
    );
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
fn pass_paints_exclude_failed_attempts_and_restart_on_manual_retry() {
    let mut canvas = board();
    canvas.rgb.fill([0; 3]);
    let mut job = Job::restore(checkpoint(), vec![Mark::Open; 2], &canvas).expect("job");
    let mut view = Snapshot::default();
    assert_eq!(job.fetch(2), [0, 1], "legacy first pass");
    job.intent_logged(0);
    job.transition(0, Mark::Accepted);
    job.intent_logged(1);
    job.transition(1, Mark::Unresolved);
    job.report(&mut view);
    let paints = view.pass_paints.expect("active pass");
    assert_eq!((paints.initial, paints.rework), (1, 0), "one receipt");
    job.retry();
    job.report(&mut view);
    let fresh = view.pass_paints.expect("retry pass");
    assert_eq!((fresh.initial, fresh.rework), (0, 0), "reset");
    assert_eq!(view.accepted, 1, "original receipt retained");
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
fn deferring_an_unsent_intent_preserves_its_durable_state() {
    let (mut job, answer) = active_lease();
    let proof = candidate(&mut job, "one", answer).expect("solution");
    let _charge = job.changes();
    job.intent_logged(proof.index);
    job.defer_intent(proof.index);
    assert_eq!(job.pending(), 0, "no requests blocking resynchronization");
    assert_eq!(job.dirty(), 0, "durable pending stays intact");
    job.intent_logged(proof.index);
    job.transition(proof.index, Mark::Accepted);
    job.defer_intent(proof.index);
    assert_eq!(
        job.accepted(),
        1,
        "a stale withdrawal cannot reopen a receipt"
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
fn conflict_blocks_repricing_but_not_a_sibling_lease() {
    let (mut job, first, second) = sibling_leases();
    let reply = answer_for(first);
    let proof = candidate(&mut job, "one", reply).expect("first solution");
    job.intent_logged(proof.index);
    job.conflict(proof.index);
    assert_eq!(job.pending(), 0, "the rejected POST no longer blocks sync");
    assert!(job.fetch(2).is_empty(), "wait for a confirmed snapshot");
    assert!(!job.only_deferred(), "a sibling is still computing");
    job.offer(proof.index, CHALLENGE);
    assert_eq!(job.available(), 0, "ignore a stale quote during quarantine");
    assert!(
        candidate(&mut job, "one", reply).is_none(),
        "the rejected proof cannot be replayed"
    );
    assert!(
        candidate(&mut job, "one", answer_for(second)).is_some(),
        "the sibling can finish before reconciliation"
    );
}

fn conflict_with_pending_sibling() -> (Job, Pixel) {
    let (mut job, first, second) = sibling_leases();
    for work in [first, second] {
        let proof = candidate(&mut job, "one", answer_for(work)).expect("solution");
        job.intent_logged(proof.index);
    }
    job.observe(first.pixel);
    job.conflict(0);
    (job, second.pixel)
}

#[test]
fn conflict_group_counts_each_pending_receipt_once() {
    let (mut job, _) = conflict_with_pending_sibling();
    job.conflict(0);
    assert_eq!(job.deferred(), 1, "one rejected request");
    assert!(!job.only_deferred(), "a second receipt is outstanding");
    job.conflict(1);
    let budget = Mark::Budget {
        slices: 1,
        conflicts: 1,
        revoked: 0,
    };
    assert_eq!(job.changes(), [(0, budget), (1, budget)], "charge once");
    assert!(job.only_deferred(), "refresh the tail without waiting");
    assert!(!job.complete(), "both pixels still need reconciliation");
    let mut view = Snapshot::default();
    job.report(&mut view);
    assert_eq!(view.queued, 2, "quarantined points remain outstanding");
    assert_eq!(job.unpriced(), 0, "no prices before reconciliation");
}

fn replayed_pair() -> Job {
    let (mut job, second) = conflict_with_pending_sibling();
    job.conflict(1);
    let _budgets = job.changes();
    job.observe(second);
    job.observe(Pixel::default());
    for index in [0, 1, 0, 1] {
        job.release_conflict(index);
    }
    job.observe(Pixel {
        rgb: [0; 3],
        ..second
    });
    job
}

#[test]
fn conflict_group_uses_replayed_colors_and_reprices_each_miss_once() {
    let mut job = replayed_pair();
    let mut view = Snapshot::default();
    job.report(&mut view);
    assert_eq!(view.matched, 1, "a confirmed match is a one-shot success");
    assert_eq!(view.on_board, 0, "later edits still affect the live count");
    assert_eq!(view.queued, 1, "only the final mismatch needs a quote");
    let recorded = job.changes();
    assert_eq!(recorded, [(1, Mark::Matched)], "one saved match");
    assert_eq!(job.deferred(), 0, "nothing left in quarantine");
    assert_eq!(job.fetch(2), [0], "one fresh quote despite two releases");
}

fn exhausted_job() -> Job {
    let last = Mark::Budget {
        slices: 3,
        conflicts: 0,
        revoked: 0,
    };
    let mut job = Job::restore(checkpoint(), vec![last, Mark::Matched], &board()).expect("job");
    let mut answer = next_lease(&mut job);
    answer.nonce = None;
    answer.hashes = 256;
    assert!(
        job.resolve_batch("one", &[answer], |_| panic!("no proof")),
        "last slice"
    );
    assert_eq!(job.unresolved(), 1, "no more slices");
    job
}

#[test]
fn reconcile_exhausted_work_only_if_the_final_replay_color_matches() {
    let mut job = exhausted_job();
    let pixel = job.pixel(0).expect("first target");
    job.observe(pixel);
    job.observe(Pixel::default());
    job.reconcile_exhausted();
    assert_eq!(job.unresolved(), 1, "latest color is wrong");
    let mut matched = exhausted_job();
    matched.observe(pixel);
    matched.reconcile_exhausted();
    assert_eq!(matched.unresolved(), 0, "no retry for a match");
    assert!(matched.complete(), "no new attempt");
}

#[test]
fn reconcile_exhausted_keeps_a_sibling_conflict_quarantined() {
    let mut canvas = board();
    canvas.rgb.fill([0; 3]);
    let mut job = Job::restore(checkpoint(), vec![Mark::Open; 2], &canvas).expect("job");
    assert_eq!(job.fetch(2), [0, 1], "two missing targets");
    job.offer(0, CHALLENGE);
    for _ in 0..4 {
        exhaust_slice(&mut job);
    }
    job.intent_logged(1);
    job.conflict(1);
    job.observe(job.pixel(0).expect("first target"));
    let _prior = job.changes();
    job.reconcile_exhausted();
    assert_eq!(job.changes(), [(0, Mark::Matched)], "save the match");
    assert_eq!(job.unresolved(), 0, "no retry for the first target");
    assert!(job.only_deferred(), "still waiting for the 409 snapshot");
    assert!(job.fetch(2).is_empty(), "no premature reprice");
}

#[test]
fn conflict_recovery_skips_a_fresh_match_without_reopening_other_targets() {
    let (mut job, _) = conflict_with_pending_sibling();
    job.transition(1, Mark::Unresolved);
    assert!(job.only_deferred(), "manual retries do not delay the tail");
    let mut marks = vec![Mark::Pending; 2];
    for (index, mark) in job.changes() {
        marks[index] = mark;
    }
    let mut fresh = board();
    fresh.rgb.swap(0, 1);
    let mut restored = Job::restore(checkpoint(), marks, &fresh).expect("fresh board");
    assert!(restored.complete(), "only the unresolved sibling remains");
    assert_eq!(restored.unresolved(), 1, "no automatic sibling retry");
    assert_eq!(restored.changes(), [(0, Mark::Matched)], "match on restore");
    assert!(restored.fetch(2).is_empty(), "no redundant quote");
}

fn reject_next(job: &mut Job) {
    let reply = next_lease(job);
    let proof = candidate(job, "one", reply).expect("solution");
    job.intent_logged(proof.index);
    job.conflict(proof.index);
}

#[test]
fn conflict_on_last_slice_needs_manual_retry() {
    let spent = Mark::Budget {
        slices: 3,
        conflicts: 0,
        revoked: 1,
    };
    let mut job = Job::restore(checkpoint(), vec![spent, Mark::Matched], &board()).expect("job");
    reject_next(&mut job);
    job.release_conflict(0);
    assert!(job.complete(), "the slice budget also limits conflicts");
    assert!(!job.only_deferred(), "no refresh for a finished job");
    assert_eq!(job.unresolved(), 1, "only manual retry is possible");
    assert_eq!(job.unpriced(), 0, "no automatic fifth lease");
    job.retry();
    reject_next(&mut job);
    assert!(job.only_deferred(), "a new pass has a new retry budget");
}

#[test]
fn conflicts_survive_recovery() {
    let (mut job, mut reply) = active_lease();
    for _ in 0..2 {
        assert!(candidate(&mut job, "one", reply).is_some(), "valid lease");
        job.transition(0, Mark::Pending);
        job.conflict(0);
        assert!(job.only_deferred(), "the matching sibling is finished");
        job = resume(job);
        assert_eq!(job.deferred(), 0, "restore already has a fresh board");
        reply = next_lease(&mut job);
    }
    assert!(candidate(&mut job, "one", reply).is_some(), "last attempt");
    job.transition(0, Mark::Pending);
    job.conflict(0);
    assert!(job.complete(), "last conflict ends automatic retries");
    assert_eq!(job.unresolved(), 1, "conflict budget exhausted");
    assert_eq!(job.deferred(), 0, "no more automatic refreshes");
    assert!(resume(job).complete(), "exhaustion is durable");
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
