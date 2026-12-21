use super::{
    Job, Maintenance, Mark, PaintMode, all, blank, collection, layer, paint, refreshed, tick,
};
use model::ImageState;
use std::time::Instant;
use storage::{Checkpoint, RepairProgress, RepairTerminal};

fn repair_and_defense() -> Checkpoint {
    collection(vec![
        layer(PaintMode::Repair, &[0, 1]),
        layer(PaintMode::Defend, &[2, 3]),
    ])
}

fn completed_progress() -> RepairProgress {
    RepairProgress {
        terminal: Some(RepairTerminal::Finished),
        ..RepairProgress::default()
    }
}

#[test]
fn a_repair_terminal_is_staged_even_when_no_marks_changed() {
    let now = Instant::now();
    let saved = repair_and_defense();
    let mut job = Job::restore(saved, vec![Mark::Accepted; 4], &super::colored()).expect("job");
    let _ = job.repair_updates();
    tick(&mut job, now, Maintenance::Check);
    refreshed(&mut job, now, Maintenance::Watch);
    assert!(job.changes().is_empty(), "no new marks");
    assert!(job.dirty() > 0, "keep the empty round durable");
    let updates = job.repair_updates();
    assert_eq!(updates.len(), 1, "only the finished repair");
    assert_eq!(updates[0].0, 0, "first layer finished");
    assert_eq!(
        updates[0].1.terminal,
        Some(RepairTerminal::Finished),
        "closed"
    );
    tick(&mut job, now, Maintenance::Watch);
    assert!(job.repair_updates().is_empty(), "no unchanged progress");
}

#[test]
fn an_edit_or_restart_cannot_restart_a_completed_repair() {
    let mut saved = repair_and_defense();
    saved.images[0].repair = completed_progress();
    let mut job = Job::restore(saved, vec![Mark::Matched; 4], &blank()).expect("resume");
    let now = Instant::now();
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(8), [2, 3], "only defense can correct");
    paint(&mut job, 2);
    paint(&mut job, 3);
    tick(&mut job, super::later(now), Maintenance::Watch);
    let state = super::report(&job).images[0].state;
    assert_eq!(state, ImageState::Finished, "preserve completion");
}

#[test]
fn a_restored_budget_stops_on_the_third_stalled_round() {
    let now = Instant::now();
    let mut saved = all(PaintMode::Repair);
    saved.images[0].repair.best = Some(1);
    saved.images[0].repair.stalled = 2;
    let mut job = Job::restore(saved, vec![Mark::Unresolved; 4], &blank()).expect("resume");
    tick(&mut job, now, Maintenance::Check);
    refreshed(&mut job, now, Maintenance::Done);
    let updates = job.repair_updates();
    assert_eq!(updates[0].1.stalled, 3, "stalled rounds survive restart");
    assert_eq!(
        updates[0].1.terminal,
        Some(RepairTerminal::Incomplete),
        "stop"
    );
    assert!(job.fetch(8).is_empty(), "no fourth automatic round");
    job.retry();
    assert_eq!(job.fetch(8), [0, 1, 2, 3], "new manual pass");
    assert_eq!(job.saved().images[0].repair.stalled, 0, "reset budget");
}

#[test]
fn a_partly_drawn_defender_keeps_watching_while_queued() {
    let mut saved = super::mixed(PaintMode::Once);
    saved.images[1].mode = PaintMode::Defend;
    saved.images[1].repair.started = true;
    let marks = vec![Mark::Open, Mark::Open, Mark::Matched, Mark::Open];
    let mut board = blank();
    board.rgb[2] = [9; 3];
    let mut job = Job::restore(saved, marks, &board).expect("two started pictures");
    job.observe(super::erased(2));
    assert_eq!(job.fetch(4), [2, 0, 1], "repair while queued");
    paint(&mut job, 0);
    paint(&mut job, 1);
    tick(&mut job, Instant::now(), Maintenance::Working);
    assert_eq!(job.fetch(4), [3], "only now draw the rest");
}

#[test]
fn confirmed_transport_miss_reopens_defense_without_a_second_barrier() {
    let mut job = super::shared_defense();
    let now = Instant::now();
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(4), [1], "outgoing POST");
    job.intent_logged(1);
    job.defer_intent(1);
    job.confirm_miss(1);
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(4), [1, 2, 3], "no second check");
}

#[test]
fn a_second_confirmed_loss_cools_down_without_an_extra_read() {
    let now = Instant::now();
    let mut job = super::shared_defense();
    refreshed(&mut job, now, Maintenance::Working);
    job.observe(super::erased(0));
    assert_eq!(job.fetch(1), [0], "defensive request");
    job.intent_logged(0);
    job.defer_intent(0);
    job.confirm_miss(0);
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(4), [1], "foreground moves during cooldown");
    tick(&mut job, super::later(now), Maintenance::Working);
    assert_eq!(job.fetch(4), [0], "known miss after cooldown");
}

#[test]
fn stopping_a_defender_with_exhausted_work_does_not_disable_manual_retry() {
    let mut marks = vec![Mark::Accepted; 4];
    marks[1] = Mark::Rework {
        slices: 4,
        conflicts: 0,
        revoked: 0,
    };
    let mut job = Job::restore(all(PaintMode::Once), marks, &blank()).expect("once");
    tick(&mut job, Instant::now(), Maintenance::Done);
    assert!(job.fetch(4).is_empty(), "never resume the former defender");
    job.retry();
    assert_eq!(job.fetch(4), [1], "operator explicitly retried the miss");
}

#[test]
fn a_confirmed_transport_miss_stays_manual_for_once() {
    let now = Instant::now();
    let mut job = Job::restore(all(PaintMode::Once), vec![Mark::Open; 4], &blank()).expect("job");
    for index in job.fetch(4) {
        job.intent_logged(index);
        job.defer_intent(index);
        job.confirm_miss(index);
    }
    refreshed(&mut job, now, Maintenance::Done);
    assert!(job.fetch(4).is_empty(), "manual only");
    assert_eq!(job.unresolved(), 4, "all misses remain retryable");
}

#[test]
fn a_later_defense_failure_waits_for_its_own_confirmed_read() {
    let now = Instant::now();
    let saved = all(PaintMode::Defend);
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &blank()).expect("job");
    assert_eq!(job.fetch(4), [0, 1, 2, 3], "foreground");
    job.transition(0, Mark::Unresolved);
    tick(&mut job, now, Maintenance::Check);
    job.transition(1, Mark::Unresolved);
    refreshed(&mut job, now, Maintenance::Working);
    assert_eq!(job.fetch(4), [0], "only the earlier failure");
    let next = super::later(now);
    tick(&mut job, next, Maintenance::Check);
    refreshed(&mut job, next, Maintenance::Working);
    assert_eq!(job.fetch(4), [1], "later failure checked separately");
}

#[test]
fn the_new_once_can_revisit_an_older_owners_terminal_pixel() {
    let mut saved = collection(vec![
        layer(PaintMode::Once, &[0, 1, 2, 3]),
        layer(PaintMode::Once, &[1]),
    ]);
    saved.images[0].repair = completed_progress();
    let mut marks = vec![Mark::Accepted; 4];
    marks[1] = Mark::Revisit;
    let mut job = Job::restore(saved, marks, &blank()).expect("new Once");
    assert_eq!(job.fetch(4), [1], "explicit new pass");
    let view = super::report(&job);
    assert_eq!(view.images[0].state, ImageState::Finished, "old");
    assert_eq!(view.images[1].state, ImageState::Drawing, "new");
}

#[test]
fn a_stopped_defender_does_not_transfer_its_correction_to_once() {
    let saved = all(PaintMode::Once);
    let mut marks = vec![Mark::Accepted; 4];
    marks[1] = Mark::Rework {
        slices: 0,
        conflicts: 0,
        revoked: 0,
    };
    let mut job = Job::restore(saved, marks, &blank()).expect("defense removed");
    tick(&mut job, Instant::now(), Maintenance::Done);
    assert!(job.fetch(4).is_empty(), "no automatic repeat");
}

#[test]
fn background_check_does_not_confirm_another_repair_that_completed_later() {
    let now = Instant::now();
    let saved = collection(vec![
        layer(PaintMode::Repair, &[0, 1]),
        layer(PaintMode::Repair, &[2, 3]),
    ]);
    let mut job = Job::restore(saved, vec![Mark::Open; 4], &blank()).expect("two repairs");
    for index in job.fetch(4) {
        paint(&mut job, index);
    }
    tick(&mut job, now, Maintenance::Check);
    for index in job.fetch(4) {
        paint(&mut job, index);
    }
    tick(&mut job, now, Maintenance::Watch);
    refreshed(&mut job, now, Maintenance::Watch);
    tick(&mut job, super::later(now), Maintenance::Check);
    refreshed(&mut job, super::later(now), Maintenance::Done);
}
