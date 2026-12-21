use super::{Checkpoint, FIRST, Mark, Pixel, SPENT, Store, checkpoint, legacy_blob};
use crate::{Preferences, RepairProgress, RepairTerminal, SavedJob};
use model::{ImageControl, Order, PaintMode};
use std::path::Path;

const SECOND: Pixel = Pixel { x: 13, ..FIRST };
const THIRD: Pixel = Pixel { x: 15, ..FIRST };
const RETRY: Mark = Mark::Rework {
    slices: 3,
    conflicts: 1,
    revoked: 2,
};

fn overlapping() -> Checkpoint {
    let mut other = checkpoint();
    other.request.path = "other.png".into();
    other.request.position = Some((13, 30));
    other.request.width = Some(3);
    other.request.order = Order::Random;
    other.size = (3, 1);
    other.pixels = vec![THIRD, SECOND];
    other
}

fn collection() -> SavedJob {
    let mut saved = checkpoint();
    saved.start_image(PaintMode::Defend);
    let mut marks = vec![Mark::Pending, SPENT];
    saved
        .append_image(&mut marks, overlapping(), PaintMode::Repair)
        .expect("share one pixel");
    (saved, marks)
}

#[test]
fn pre_manifest_blob_keeps_once_when_another_image_is_added() {
    let store = Store::open(Path::new(":memory:")).expect("open");
    let blob = legacy_blob(&checkpoint());
    let _ = store
        .0
        .execute("INSERT INTO job VALUES(1,?1,2)", [blob])
        .expect("pre-manifest target");
    // Pre-manifest Postcard tags: a pending intent followed by a spent budget.
    let _ = store
        .0
        .execute("INSERT INTO progress VALUES(0,X'020105070201')", [])
        .expect("pre-manifest journal");
    let (mut saved, mut marks) = store.load().expect("load").expect("target");
    assert!(saved.images.is_empty(), "implicit Once");
    saved
        .append_image(&mut marks, overlapping(), PaintMode::Defend)
        .expect("upgrade");
    assert_eq!(saved.images[0].mode, PaintMode::Once, "never auto-defend");
    assert_eq!(saved.images[0].indices, [0, 1], "retain original pass");
    assert_eq!(marks, [Mark::Pending, SPENT, Mark::Open], "retain budget");
}

#[test]
fn shared_targets_keep_per_image_order_and_pause_across_restart() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("state.sqlite3");
    let mut store = Store::open(&path).expect("open");
    let (mut saved, mut marks) = collection();
    assert_eq!(marks, [Mark::Pending, SPENT, Mark::Open], "new work only");
    marks[2] = RETRY;
    saved
        .edit_image(&mut marks, 0, ImageControl::Pause)
        .expect("pause first");
    store.replace_with_marks(&saved, &marks).expect("save");
    drop(store);
    let second = Store::open(&path).expect("reopen");
    let (job, restored) = second.load().expect("read").expect("target");
    assert_eq!(job.pixels, [FIRST, SECOND, THIRD], "unique targets");
    assert_eq!(restored, [Mark::Pending, SPENT, RETRY], "journal order");
    check_layers(&job);
}

fn check_layers(job: &Checkpoint) {
    let first = &job.images[0];
    let next = &job.images[1];
    assert!(first.paused && !next.paused, "independent pause");
    assert_eq!(first.mode, PaintMode::Defend, "first policy");
    assert_eq!(next.mode, PaintMode::Repair, "second policy");
    assert_eq!(first.indices, [0, 1], "original traversal");
    assert_eq!(next.indices, [2, 1], "reversed traversal");
    assert_eq!(next.request.order, Order::Random, "traversal setting");
}

#[test]
fn stop_reindexes_survivors_including_paused_shared_pixels() {
    let (mut job, mut marks) = collection();
    marks[2] = RETRY;
    job.edit_image(&mut marks, 1, ImageControl::Pause)
        .expect("pause survivor");
    job.edit_image(&mut marks, 0, ImageControl::Stop)
        .expect("remove original image");
    assert_eq!(job.pixels, [SECOND, THIRD], "keep the shared target");
    assert_eq!(marks, [SPENT, RETRY], "compact matching marks");
    assert_eq!(job.images[0].indices, [1, 0], "traversal remapped");
    assert_eq!(job.size, (3, 1), "surviving size");
    assert_eq!(job.request.position, Some((13, 30)), "surviving origin");
    assert_eq!(job.request.path, Path::new("other.png"), "surviving path");
    assert!(job.images[0].paused, "preserve pause on stop");
    job.edit_image(&mut marks, 0, ImageControl::Resume)
        .expect("resume survivor");
    assert!(!job.images[0].paused, "resumed");
}

#[test]
fn conflicting_last_pixel_cannot_partially_append_over_a_paused_image() {
    let mut saved = checkpoint();
    let mut marks = vec![Mark::Pending, Mark::Accepted];
    saved
        .edit_image(&mut marks, 0, ImageControl::Pause)
        .expect("pause old target");
    let mut other = overlapping();
    other.pixels[1].rgb = [0; 3];
    let rejected = saved.append_image(&mut marks, other, PaintMode::Defend);
    assert!(rejected.is_err(), "reject competing colors");
    assert_eq!(saved.pixels, [FIRST, SECOND], "no extra unowned pixel");
    assert_eq!(saved.images.len(), 1, "no new image");
    assert_eq!(marks, [Mark::Pending, Mark::Accepted], "no journal edit");
}

#[test]
fn appending_to_legacy_rejects_different_author_event_or_destination() {
    for change in [
        |other: &mut Checkpoint| other.endpoint = "elsewhere".into(),
        |other: &mut Checkpoint| other.author = "another".into(),
        |other: &mut Checkpoint| other.ends_at = "tomorrow".into(),
        |other: &mut Checkpoint| other.board_size = (900, 800),
        |other: &mut Checkpoint| other.request.dry_run = false,
        |other: &mut Checkpoint| other.start_image(PaintMode::Once),
        |other: &mut Checkpoint| other.pixels[1] = THIRD,
    ] {
        let mut saved = checkpoint();
        let mut marks = vec![Mark::Accepted, SPENT];
        let mut other = overlapping();
        change(&mut other);
        let rejected = saved.append_image(&mut marks, other, PaintMode::Defend);
        assert!(rejected.is_err(), "reject incompatible proposal");
        assert!(saved.images.is_empty(), "no partial legacy upgrade");
        assert_eq!(marks, [Mark::Accepted, SPENT], "preserve receipts");
    }
}

#[test]
fn invalid_control_cannot_upgrade_or_erase_a_legacy_job() {
    let mut job = checkpoint();
    let mut marks = vec![Mark::Pending, SPENT];
    let last = job.edit_image(&mut marks, 0, ImageControl::Stop);
    let unknown = job.edit_image(&mut marks, 1, ImageControl::Pause);
    assert!(last.is_err() && unknown.is_err(), "reject invalid index");
    assert!(job.images.is_empty(), "still legacy");
    assert_eq!(marks, [Mark::Pending, SPENT], "still resumable");
}

#[test]
fn new_once_rechecks_live_receipts_but_keeps_simulated_colors() {
    for dry in [true, false] {
        let mut saved = checkpoint();
        let mut other = checkpoint();
        saved.request.dry_run = dry;
        other.request.dry_run = dry;
        let mut marks = vec![Mark::Matched, Mark::Accepted];
        saved
            .append_image(&mut marks, other, PaintMode::Once)
            .expect("share all");
        if dry {
            assert_eq!(marks, [Mark::Matched, Mark::Accepted], "remember dry RGB");
        } else {
            assert_eq!(marks, [Mark::Revisit; 2], "not background work");
        }
    }
}

#[test]
fn invalid_manifest_cannot_replace_the_current_job() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    store.replace(&checkpoint(), false).expect("start");
    for corrupt in [
        |job: &mut Checkpoint| job.images[1].indices = vec![2, 2],
        |job: &mut Checkpoint| job.images[1].indices = vec![1],
        |job: &mut Checkpoint| job.images[1].indices = vec![usize::MAX],
        |job: &mut Checkpoint| job.images[1].indices.clear(),
        |job: &mut Checkpoint| job.images[1].request.dry_run = false,
        |job: &mut Checkpoint| job.request.order = Order::Center,
        |job: &mut Checkpoint| job.pixels[2] = SECOND,
        |job: &mut Checkpoint| job.pixels[2].x = 16,
        |job: &mut Checkpoint| job.board_size = (15, 1024),
        |job: &mut Checkpoint| job.images[1].size.0 = u32::MAX,
    ] {
        let (mut job, _) = collection();
        corrupt(&mut job);
        assert!(store.replace(&job, true).is_err(), "refuse corrupt job");
    }
}

#[test]
fn corrupt_saved_membership_cannot_resume_or_downgrade_to_legacy() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    let (job, marks) = collection();
    store.replace_with_marks(&job, &marks).expect("save");
    let mut blob: Vec<u8> = store
        .0
        .query_row("SELECT target FROM job", [], |row| row.get(0))
        .expect("serialized target");
    *blob.last_mut().expect("final index") = 3;
    let _ = store
        .0
        .execute("UPDATE job SET target=?1", [blob])
        .expect("simulate damaged index");
    assert!(store.load().is_err(), "reject out-of-range membership");
}

#[test]
fn journal_failure_rolls_back_both_target_and_marks() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    store.replace(&checkpoint(), false).expect("start");
    store.record(&[(0, Mark::Pending)]).expect("intent");
    let (job, marks) = collection();
    let short = store.replace_with_marks(&job, &marks[..2]);
    assert!(short.is_err(), "refuse mismatched marks");
    store
        .0
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON progress
             BEGIN SELECT RAISE(ABORT, 'journal unavailable'); END;",
        )
        .expect("fail journal after target update");
    let failure = store.replace_with_marks(&job, &marks);
    assert!(failure.is_err(), "report the aborted write");
    let (saved, old) = store.load().expect("read").expect("original");
    assert_eq!(saved.pixels, [FIRST, SECOND], "original target");
    assert_eq!(old, [Mark::Pending, Mark::Open], "original intent");
}

fn long_row() -> Checkpoint {
    let mut job = checkpoint();
    job.request.position = Some((0, 0));
    job.request.width = None;
    job.size = (2050, 1);
    job.board_size = job.size;
    job.pixels = (0..2050)
        .map(|column| Pixel {
            x: column,
            y: 0,
            ..FIRST
        })
        .collect();
    job.start_image(PaintMode::Defend);
    job
}

#[test]
fn full_replacement_clears_stale_pages_and_writes_the_last_partial_page() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    let job = long_row();
    store.replace(&job, false).expect("start");
    store.record(&[(1024, Mark::Pending)]).expect("old page");
    let mut marks = vec![Mark::Open; 2050];
    marks[1023] = SPENT;
    marks[2049] = RETRY;
    store.replace_with_marks(&job, &marks).expect("save");
    let (_, restored) = store.load().expect("load").expect("saved");
    assert_eq!(restored, marks, "sparse pages across a deleted middle page");
}

const STALLED: RepairProgress = RepairProgress {
    best: Some(1),
    stalled: 3,
    terminal: Some(RepairTerminal::Incomplete),
    started: true,
};

#[test]
fn progress_commits_without_replacing_the_frozen_targets() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    let (job, marks) = collection();
    store.replace_with_marks(&job, &marks).expect("save");
    store
        .0
        .execute_batch(
            "CREATE TRIGGER no_insert BEFORE INSERT ON job BEGIN SELECT RAISE(ABORT,'insert'); END;
         CREATE TRIGGER no_update BEFORE UPDATE ON job BEGIN SELECT RAISE(ABORT,'update'); END;",
        )
        .expect("reject full manifest writes");
    store
        .apply_progress(
            &[(2, Mark::Unresolved)],
            &Preferences::default(),
            &[(1, STALLED)],
        )
        .expect("write progress and exhausted budget");
    let (saved, current) = store.load().expect("load").expect("job");
    assert_eq!(current[2], Mark::Unresolved, "saved pixel");
    assert_eq!(saved.images[1].repair, STALLED, "saved layer budget");
}

#[test]
fn invalid_repair_rolls_back_settings_marks_and_prior_layers() {
    let mut store = Store::open(Path::new(":memory:")).expect("open");
    let (job, marks) = collection();
    store.replace_with_marks(&job, &marks).expect("save");
    let settings = Preferences {
        author: Some("replacement".into()),
        ..Preferences::default()
    };
    let failures = [(1, STALLED), (2, STALLED)];
    let attempt = store.apply_progress(&[(1, Mark::Pending)], &settings, &failures);
    assert!(attempt.is_err(), "unknown layer must abort the batch");
    let (saved, current) = store.load().expect("load").expect("job");
    let author: Option<String> = store.get("author").expect("settings");
    assert!(author.is_none(), "no partial setting");
    assert_eq!(current, marks, "no partial pixel");
    assert_eq!(
        saved.images[1].repair,
        RepairProgress::default(),
        "no partial budget"
    );
}

fn old_manifest(path: &Path) -> Vec<Mark> {
    let mut store = Store::open(path).expect("open");
    let (job, marks) = collection();
    store.replace_with_marks(&job, &marks).expect("save");
    let original = postcard::to_stdvec(&([1_u8, 0xff, 1], &job)).expect("first manifest");
    store
        .0
        .execute_batch("DROP TABLE image_progress")
        .expect("old schema");
    let _ = store
        .0
        .execute("UPDATE job SET target=?1", [original])
        .expect("old job");
    marks
}

#[test]
fn upgrading_original_manifest_preserves_marks_and_enables_image_updates() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("state.sqlite3");
    let marks = old_manifest(&path);
    let mut upgraded = Store::open(&path).expect("upgrade");
    upgraded
        .apply_progress(&[], &Preferences::default(), &[(1, STALLED)])
        .expect("save");
    let (saved, restored) = upgraded.load().expect("load").expect("job");
    assert_eq!(restored, marks, "existing marks remain");
    assert_eq!(saved.images[1].repair, STALLED, "new progress supported");
}

#[test]
fn missing_repair_table_cannot_silently_restart_a_finished_pass() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("state.sqlite3");
    let mut store = Store::open(&path).expect("open");
    let (mut job, marks) = collection();
    job.images[1].repair = STALLED;
    store.replace_with_marks(&job, &marks).expect("save");
    store
        .0
        .execute_batch("DROP TABLE image_progress")
        .expect("corrupt database");
    drop(store);
    let restarted = Store::open(&path).expect("reopen");
    assert!(
        restarted.load().is_err(),
        "do not reset the exhausted budget"
    );
}

fn stop_first(store: &mut Store) {
    let (mut edited, mut progress) = store.load().expect("load").expect("job");
    edited
        .edit_image(&mut progress, 0, ImageControl::Stop)
        .expect("remove first");
    store
        .replace_with_marks(&edited, &progress)
        .expect("reindex");
}

#[test]
fn repair_survives_layer_removal_restart_and_new_job() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("state.sqlite3");
    let mut store = Store::open(&path).expect("open");
    let (job, marks) = collection();
    store.replace_with_marks(&job, &marks).expect("save");
    store
        .apply_progress(&[], &Preferences::default(), &[(1, STALLED)])
        .expect("budget only");
    stop_first(&mut store);
    drop(store);
    let mut restarted = Store::open(&path).expect("restart");
    let (saved, _) = restarted.load().expect("load").expect("job");
    assert_eq!(saved.images[0].repair, STALLED, "preserve terminal budget");
    fresh_job(&mut restarted, &job);
}

fn fresh_job(store: &mut Store, job: &Checkpoint) {
    store.finish().expect("finish");
    store.replace(job, false).expect("new job");
    let (fresh, _) = store.load().expect("read").expect("job");
    assert_eq!(
        fresh.images[0].repair,
        RepairProgress::default(),
        "new budget"
    );
}

#[test]
fn paused_and_defending_images_cannot_be_retried() {
    let (mut job, mut marks) = collection();
    job.images[0].repair.started = true;
    job.images[1].repair = STALLED;
    marks[0] = Mark::Unresolved;
    marks[2] = Mark::Unresolved;
    let defend = job.edit_image(&mut marks, 0, ImageControl::Retry);
    assert!(defend.is_err(), "no retry control for Defend");
    job.edit_image(&mut marks, 1, ImageControl::Pause)
        .expect("pause");
    let paused = job.edit_image(&mut marks, 1, ImageControl::Retry);
    assert!(paused.is_err(), "no retry while paused");
    job.edit_image(&mut marks, 1, ImageControl::Resume)
        .expect("resume");
    assert_eq!(
        job.images[1].repair, STALLED,
        "resume cannot reset a budget"
    );
}

#[test]
fn retry_reopens_only_selected_unresolved_pixels_and_resets_its_budget() {
    let (mut job, mut marks) = collection();
    job.images[0].repair.started = true;
    job.images[1].repair = STALLED;
    marks[0] = Mark::Unresolved;
    marks[2] = Mark::Unresolved;
    job.edit_image(&mut marks, 1, ImageControl::Retry)
        .expect("explicit retry");
    assert_eq!(
        marks,
        [Mark::Unresolved, SPENT, Mark::Open],
        "isolate misses"
    );
    assert!(job.images[0].repair.started, "keep the other started image");
    assert_eq!(job.images[1].repair, RepairProgress::default(), "new pass");
}

#[test]
fn stalled_repair_can_retry_even_when_all_receipts_are_terminal() {
    let (mut job, mut marks) = collection();
    marks.fill(Mark::Accepted);
    job.images[1].repair = STALLED;
    job.edit_image(&mut marks, 1, ImageControl::Retry)
        .expect("new check");
    assert_eq!(marks, [Mark::Accepted; 3], "preserve receipts until check");
    assert_eq!(job.images[1].repair, RepairProgress::default(), "reset");
    let again = job.edit_image(&mut marks, 1, ImageControl::Retry);
    assert!(again.is_err(), "no unresolved work");
    marks[1] = Mark::Unresolved;
    job.images[1].repair.terminal = Some(RepairTerminal::Finished);
    let finished = job.edit_image(&mut marks, 1, ImageControl::Retry);
    assert!(
        finished.is_err(),
        "other owners cannot reopen a finished repair"
    );
}
