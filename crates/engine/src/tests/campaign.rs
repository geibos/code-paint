use super::{CHALLENGE, answer_for, candidate};
use crate::{Job, Maintenance};
use model::{Board, ImageState, PaintMode, Pixel, Request, Snapshot};
use std::time::{Duration, Instant};
use storage::{Checkpoint, Layer, Mark};

fn blank() -> Board {
    Board {
        width: 4,
        height: 1,
        rgb: vec![[0; 3]; 4],
        heat: None,
    }
}

fn layer(mode: PaintMode, indices: &[usize]) -> Layer {
    Layer {
        request: Request {
            path: "image.png".into(),
            position: Some((0, 0)),
            ..Request::default()
        },
        size: (4, 1),
        mode,
        paused: false,
        repair: storage::RepairProgress::default(),
        indices: indices.to_vec(),
    }
}

fn collection(images: Vec<Layer>) -> Checkpoint {
    Checkpoint {
        endpoint: "fixture".into(),
        author: "test".into(),
        board_size: (4, 1),
        size: (4, 1),
        request: images[0].request.clone(),
        pixels: (0..4)
            .map(|column| Pixel {
                x: column,
                y: 0,
                rgb: [9; 3],
            })
            .collect(),
        images,
        ..Checkpoint::default()
    }
}

fn report(job: &Job) -> Snapshot {
    let mut view = Snapshot::default();
    job.report(&mut view);
    view
}

#[test]
fn one_foreground_keeps_its_own_traversal_and_excludes_paused_pixels() {
    let mut paused = layer(PaintMode::Defend, &[0]);
    paused.paused = true;
    let saved = collection(vec![
        paused,
        layer(PaintMode::Defend, &[2, 1]),
        layer(PaintMode::Once, &[3]),
    ]);
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &blank()).expect("valid job");
    assert_eq!(job.fetch(10), [2, 1], "one image in user order");
    let view = report(&job);
    assert_eq!(view.generation, job.generation(), "list identity");
    assert_eq!(view.images[0].state, ImageState::Paused, "skip");
    assert_eq!(view.images[1].state, ImageState::Drawing, "current");
    assert_eq!(view.images[2].state, ImageState::Queued, "wait");
}

#[track_caller]
fn tick(job: &mut Job, now: Instant, expected: Maintenance) {
    assert_eq!(job.maintain(now, false), expected, "live updates");
}

#[track_caller]
fn refreshed(job: &mut Job, now: Instant, expected: Maintenance) {
    assert_eq!(job.maintain(now, true), expected, "snapshot and replay");
}

fn mixed(first: PaintMode) -> Checkpoint {
    collection(vec![layer(first, &[0, 1]), layer(PaintMode::Once, &[2, 3])])
}

fn later(now: Instant) -> Instant {
    now.checked_add(Duration::from_secs(10))
        .expect("short delay")
}

fn erased(column: u16) -> Pixel {
    Pixel {
        x: column,
        ..Pixel::default()
    }
}

fn colored() -> Board {
    let mut canvas = blank();
    canvas.rgb.fill([9; 3]);
    canvas
}

fn all(mode: PaintMode) -> Checkpoint {
    collection(vec![layer(mode, &[0, 1, 2, 3])])
}

fn paint(job: &mut Job, index: usize) {
    job.intent_logged(index);
    job.transition(index, Mark::Accepted);
    job.observe(job.pixel(index).expect("target"));
}

const fn lanes(initial: usize, rework: usize) -> model::PaintLanes {
    model::PaintLanes { initial, rework }
}

#[test]
fn pass_paints_count_each_defense_receipt_once_even_on_the_same_target() {
    let mut job = Job::restore(all(PaintMode::Defend), vec![Mark::Open; 4], &blank()).expect("job");
    let now = Instant::now();
    for index in job.fetch(4) {
        paint(&mut job, index);
    }
    tick(&mut job, now, Maintenance::Watch);
    for instant in [now, later(now)] {
        job.observe(erased(0));
        tick(&mut job, instant, Maintenance::Working);
        assert_eq!(job.fetch(4), [0], "lost target");
        paint(&mut job, 0);
        job.transition(0, Mark::Accepted);
    }
    let view = report(&job);
    assert_eq!(view.pass_paints, Some(lanes(4, 2)), "successful writes");
    assert_eq!((view.passed, view.accepted), (4, 6), "unique vs receipts");
}

#[test]
fn pass_paints_resume_rework_without_guessing_the_route_of_old_receipts() {
    let spent = Mark::Rework {
        slices: 1,
        conflicts: 0,
        revoked: 0,
    };
    let marks = vec![spent, Mark::Accepted, Mark::Open, Mark::Pending];
    let mut canvas = colored();
    canvas.rgb[0] = [0; 3];
    canvas.rgb[2] = [0; 3];
    let mut job = Job::restore(mixed(PaintMode::Defend), marks, &canvas).expect("job");
    let before = report(&job);
    assert_eq!(before.unpriced, lanes(1, 1), "both lanes queued");
    assert_eq!(before.pass_paints, Some(lanes(0, 0)), "no new writes");
    for index in job.fetch(4) {
        paint(&mut job, index);
    }
    let after = report(&job);
    assert_eq!(after.unpriced, lanes(0, 0), "both lanes drained");
    assert_eq!(after.pass_paints, Some(lanes(1, 1)), "restored repair");
    assert_eq!(after.accepted, 3, "old receipt but not reconciled match");
}

fn shared_defense() -> Job {
    let mut canvas = blank();
    canvas.rgb[0] = [9; 3];
    let saved = collection(vec![
        layer(PaintMode::Defend, &[0, 1]),
        layer(PaintMode::Defend, &[0, 2, 3]),
    ]);
    Job::restore(saved, vec![Mark::Open; 4], &canvas).expect("job")
}

#[test]
fn shared_targets_defend_during_and_after_drawing_without_duplicate_leases() {
    let now = Instant::now();
    let mut job = shared_defense();
    refreshed(&mut job, now, Maintenance::Working);
    job.observe(Pixel::default());
    assert_eq!(job.fetch(8), [0, 1], "loss and unfinished picture only");
    job.offer(0, CHALLENGE);
    let work = job.assign("worker", 1)[0];
    job.observe(work.pixel);
    job.observe(Pixel::default());
    paint(&mut job, 1);
    tick(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "next foreground");
    assert_eq!(job.leased(), 1, "only one shared lease");
    let proof = candidate(&mut job, "worker", answer_for(work)).expect("valid lease");
    paint(&mut job, proof.index);
    let view = report(&job);
    assert_eq!(view.images[0].matching, 2, "first image protected");
    assert_eq!(view.images[1].matching, 1, "one shared pixel");
    assert_eq!(view.on_board, 2, "distinct coverage");
    assert_eq!(view.images[0].state, ImageState::Defending, "still active");
}

#[test]
fn repeated_attacks_are_cooled_by_elapsed_time_not_poll_count() {
    let now = Instant::now();
    let mut job = Job::restore(all(PaintMode::Defend), vec![Mark::Matched; 4], &colored())
        .expect("complete image");
    refreshed(&mut job, now, Maintenance::Watch);
    assert!(job.watching(), "periodic reads continue");
    job.observe(Pixel::default());
    assert_eq!(job.fetch(1), [0], "first WS loss is immediate");
    paint(&mut job, 0);
    for _ in 0..100 {
        job.observe(Pixel::default());
        tick(&mut job, now, Maintenance::Watch);
    }
    job.observe(erased(1));
    assert_eq!(job.fetch(4), [1], "different threat");
    tick(&mut job, later(now), Maintenance::Working);
    assert_eq!(job.fetch(4), [0], "retry without a new event");
    paint(&mut job, 0);
    assert_eq!(job.accepted(), 2, "receipts do not regress on loss");
}

#[test]
fn newer_ws_edit_beats_a_delayed_receipt_even_without_a_matching_echo() {
    let now = Instant::now();
    let mut canvas = colored();
    canvas.rgb[0] = [0; 3];
    let mut job = Job::restore(all(PaintMode::Defend), vec![Mark::Open; 4], &canvas)
        .expect("initial mismatch");
    assert_eq!(job.fetch(8), [0], "only missing color");
    job.intent_logged(0);
    job.observe(Pixel {
        rgb: [3; 3],
        ..Pixel::default()
    });
    tick(&mut job, now, Maintenance::Working);
    assert!(job.fetch(8).is_empty(), "one pending request");
    job.transition(0, Mark::Accepted);
    tick(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [0], "repair the newer damage");
}

#[test]
fn ambiguous_writes_need_a_new_read_and_once_stays_manual() {
    let now = Instant::now();
    let saved = mixed(PaintMode::Defend);
    let mut job = Job::restore(saved, vec![Mark::Pending; 4], &blank()).expect("crash recovery");
    refreshed(&mut job, now, Maintenance::Check);
    assert!(job.fetch(8).is_empty(), "initial sync is insufficient");
    job.observe(job.pixel(1).expect("confirmed pixel"));
    tick(&mut job, now, Maintenance::Watch);
    assert!(job.fetch(8).is_empty(), "no blind repost");
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [0], "only Defend misses");
    assert_eq!(job.unresolved(), 2, "Once stays manual");
    job.transition(0, Mark::Unresolved);
    tick(&mut job, now, Maintenance::Watch);
    tick(&mut job, later(now), Maintenance::Check);
}

#[test]
fn three_failed_repairs_stop_with_a_manual_retry_even_for_lost_receipts() {
    let mut now = Instant::now();
    let mut job = Job::restore(all(PaintMode::Repair), vec![Mark::Accepted; 4], &blank())
        .expect("old receipts");
    for _ in 0..3 {
        tick(&mut job, now, Maintenance::Check);
        refreshed(&mut job, now, Maintenance::Working);
        assert_eq!(job.fetch(8), [0, 1, 2, 3], "lost receipts");
        for index in 0..4 {
            job.transition(index, Mark::Accepted);
        }
        tick(&mut job, now, Maintenance::Watch);
        now = later(now);
    }
    tick(&mut job, now, Maintenance::Check);
    refreshed(&mut job, now, Maintenance::Done);
    assert_eq!(job.unresolved(), 4, "retain checkpoint");
    let state = report(&job).images[0].state;
    assert_eq!(state, ImageState::Incomplete, "stalled");
    job.retry();
    assert_eq!(job.fetch(8), [0, 1, 2, 3], "manual retry");
}

#[test]
fn repair_confirms_the_final_rgb_before_completing_and_unblocks_queue() {
    let now = Instant::now();
    let saved = mixed(PaintMode::Repair);
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &blank()).expect("job");
    for index in job.fetch(4) {
        paint(&mut job, index);
    }
    tick(&mut job, now, Maintenance::Check);
    job.observe(Pixel::default());
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(3), [0, 2, 3], "both lanes progress");
    for index in [0, 2, 3] {
        paint(&mut job, index);
    }
    let retry = later(now);
    tick(&mut job, retry, Maintenance::Check);
    refreshed(&mut job, retry, Maintenance::Done);
    assert_eq!(report(&job).pass_paints, Some(lanes(4, 1)), "repair round");
    assert!(!job.watching(), "no automatic work after success");
}

#[test]
fn rework_budget_survives_restoration_without_preempting_foreground() {
    let saved = mixed(PaintMode::Defend);
    let spent = Mark::Rework {
        slices: 3,
        conflicts: 0,
        revoked: 0,
    };
    let marks = vec![spent, Mark::Matched, Mark::Open, Mark::Open];
    let mut canvas = blank();
    canvas.rgb[1] = [9; 3];
    let preview = Job::preview(&saved, &marks, &canvas);
    assert_eq!(preview[0].matching, 1, "live coverage in review");
    let mut job = Job::restore(saved, marks, &canvas).expect("restored defense");
    assert_eq!(job.fetch(2), [0, 2], "foreground cannot be starved");
    job.offer(0, CHALLENGE);
    super::exhaust_slice(&mut job);
    assert_eq!(job.unresolved(), 1, "no budget reset on resume");
    assert_eq!(job.fetch(1), [3], "other job still working");
}

#[test]
fn independent_defenses_and_foreground_share_single_slot_admissions() {
    let saved = collection(vec![
        layer(PaintMode::Defend, &[0, 1]),
        layer(PaintMode::Defend, &[2]),
        layer(PaintMode::Once, &[3]),
    ]);
    let mut canvas = colored();
    canvas.rgb[3] = [0; 3];
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &canvas).expect("three images");
    for column in 0..3 {
        job.observe(erased(column));
    }
    assert_eq!(job.fetch(1), [0], "first defense");
    assert_eq!(job.fetch(1), [3], "next background slot is shared");
    assert_eq!(job.fetch(1), [2], "second defense without starvation");
    assert_eq!(job.fetch(1), [1], "back to first defense");
}

#[test]
fn queued_and_paused_images_do_not_consume_a_stale_match() {
    let now = Instant::now();
    let mut saved = mixed(PaintMode::Once);
    saved.images.push(layer(PaintMode::Defend, &[0, 1]));
    saved.images[2].paused = true;
    let mut canvas = blank();
    canvas.rgb[2] = [9; 3];
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &canvas).expect("queued image");
    assert_eq!(job.fetch(8), [0, 1], "one foreground");
    job.observe(erased(2));
    paint(&mut job, 0);
    paint(&mut job, 1);
    job.observe(erased(0));
    tick(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "no paused defense");
    paint(&mut job, 2);
    paint(&mut job, 3);
    tick(&mut job, now, Maintenance::Watch);
    assert!(job.watching(), "retain paused tasks");
}

#[test]
fn unknown_receipt_is_quarantined_even_while_other_images_work() {
    let now = Instant::now();
    let mut job = shared_defense();
    assert_eq!(job.fetch(8), [1], "missing foreground target");
    job.intent_logged(1);
    job.defer_intent(1);
    job.observe(erased(0));
    tick(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [0], "deferred intent stays out");
    assert_eq!(job.pending(), 0, "refresh can drain");
    job.observe(job.pixel(1).expect("confirmed POST"));
    assert!(job.skip_matching(1), "resolve on fresh color");
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "no duplicate POST");
}

#[test]
fn quarantined_foreground_can_flush_while_the_rest_is_queued() {
    let saved = mixed(PaintMode::Defend);
    let mut canvas = blank();
    canvas.rgb[1] = [9; 3];
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &canvas).expect("campaign");
    assert_eq!(job.fetch(8), [0], "one missing color");
    job.intent_logged(0);
    job.conflict(0);
    assert!(job.only_deferred(), "do not wait on dormant targets");
    assert!(job.fetch(8).is_empty(), "wait for replay");
    job.observe(job.pixel(0).expect("conflicting pixel"));
    job.release_conflict(0);
    refreshed(&mut job, Instant::now(), Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "covered conflict skips reprice");
}

#[test]
fn simultaneous_defenders_reconcile_shared_failures_only_once() {
    let now = Instant::now();
    let mut job = shared_defense();
    assert_eq!(job.fetch(8), [1], "first picture");
    paint(&mut job, 1);
    job.observe(erased(0));
    tick(&mut job, now, Maintenance::Working);
    let targets = job.fetch(8);
    assert_eq!(targets, [0, 2, 3], "two sources");
    for index in targets {
        job.transition(index, Mark::Unresolved);
    }
    tick(&mut job, now, Maintenance::Check);
    let view = report(&job);
    assert_eq!(view.images[0].unresolved, 1, "shared failure");
    assert_eq!(view.images[1].unresolved, 3, "shared and unique");
    job.observe(job.pixel(2).expect("late success"));
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [0, 3], "only remaining misses");
    assert_eq!(job.unresolved(), 0, "no stranded failures");
}

#[test]
fn a_repair_that_improves_earns_another_round() {
    let mut now = Instant::now();
    let mut job = Job::restore(all(PaintMode::Repair), vec![Mark::Accepted; 4], &blank())
        .expect("lost receipts");
    for success in [None, None, Some(0), None, None, Some(1)] {
        tick(&mut job, now, Maintenance::Check);
        refreshed(&mut job, now, Maintenance::Working);
        for index in job.fetch(8) {
            if Some(index) == success {
                paint(&mut job, index);
            } else {
                job.transition(index, Mark::Unresolved);
            }
        }
        now = later(now);
    }
    tick(&mut job, now, Maintenance::Check);
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "progress resets stall count");
}

mod durability;
