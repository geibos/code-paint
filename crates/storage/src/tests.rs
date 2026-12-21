use super::{Checkpoint, Mark, Preferences, Store};
use model::{Order, Pixel, Request};
use std::path::Path;
use tempfile::tempdir;

mod manifest;

fn legacy_blob(saved: &Checkpoint) -> Vec<u8> {
    postcard::to_stdvec(&(
        &saved.endpoint,
        &saved.ends_at,
        saved.board_size,
        saved.size,
        &saved.request,
        &saved.author,
        &saved.pixels,
    ))
    .expect("encode pre-manifest checkpoint")
}

#[test]
fn unreadable_extension_is_not_resumed_as_once() {
    let store = Store::open(Path::new(":memory:")).expect("create database");
    let mut blob = legacy_blob(&checkpoint());
    blob.push(1);
    let _ = store
        .0
        .execute("INSERT INTO job VALUES(1,?1,2)", [blob])
        .expect("insert corrupt target");
    assert!(store.load().is_err(), "never discard an unknown extension");
}

const SPENT: Mark = Mark::Budget {
    slices: 7,
    conflicts: 2,
    revoked: 1,
};

const FIRST: Pixel = Pixel {
    x: 12,
    y: 30,
    rgb: [128, 0, 9],
};

fn checkpoint() -> Checkpoint {
    Checkpoint {
        endpoint: "offline".into(),
        ends_at: "2026-12-31".into(),
        board_size: (1024, 1024),
        size: (2, 1),
        request: Request {
            path: "Картинки/синий лёд.png".into(),
            width: Some(2),
            height: None,
            position: Some((12, 30)),
            order: Order::Scanline,
            dry_run: true,
        },
        author: "pilot".into(),
        pixels: vec![FIRST, Pixel { x: 13, ..FIRST }],
        images: Vec::new(),
    }
}

#[test]
fn interrupted_write_survives_reopen() {
    let directory = tempdir().expect("create state directory");
    let path = directory.path().join("state.sqlite3");
    let mut store = Store::open(&path).expect("create database");
    let saved = checkpoint();
    store.replace(&saved, false).expect("start first job");
    store.record(&[(1, Mark::Pending)]).expect("persist intent");
    assert!(
        store.replace(&saved, false).is_err(),
        "replacement needs confirmation"
    );
    let identity = store.node_id().expect("create node identity");
    drop(store);

    check_reopened(&path, &saved, &identity);
}

fn check_reopened(path: &Path, saved: &Checkpoint, identity: &str) {
    let second = Store::open(path).expect("reopen database");
    let (job, marks) = second.load().expect("load job").expect("saved target");
    assert_eq!(
        job.pixels, saved.pixels,
        "the stored composite is immutable"
    );
    let restored = second.node_id().expect("restore node identity");
    assert_eq!(
        marks,
        [Mark::Open, Mark::Pending],
        "restore intent by index"
    );
    assert_eq!(restored, identity, "identity survives restart");
}

#[test]
fn checkpoint_preserves_image_path_and_placement() {
    let mut store = Store::open(Path::new(":memory:")).expect("create database");
    let saved = checkpoint();
    store.replace(&saved, false).expect("save checkpoint");
    let (job, _) = store.load().expect("read").expect("job");
    assert_eq!(
        job.request.path, saved.request.path,
        "preserve Unicode paths"
    );
    assert_eq!(job.request.position, Some((12, 30)), "restore placement");
    assert_eq!(
        job.request.order,
        Order::Scanline,
        "restore traversal order"
    );
    assert!(job.request.dry_run, "never restore an offline job as live");
    assert_eq!(job.board_size, (1024, 1024), "restore board dimensions");
    assert_eq!(job.ends_at, saved.ends_at, "restore event deadline");
    assert_eq!(job.endpoint, saved.endpoint, "restore service identity");
    assert_eq!(job.author, saved.author, "restore author");
}

#[test]
fn confirmed_replacement_clears_progress_but_keeps_preferences() {
    let mut store = Store::open(Path::new(":memory:")).expect("create database");
    let saved = checkpoint();
    store.set("author", "pilot").expect("save preference");
    store.replace(&saved, false).expect("start first job");
    store
        .record(&[(0, Mark::Pending), (0, Mark::Accepted)])
        .expect("publish");
    let (_, before) = store.load().expect("load job").expect("first target");
    assert_eq!(before, [Mark::Accepted, Mark::Open], "last change wins");
    store.replace(&saved, true).expect("replace job");
    let (_, after) = store.load().expect("load job").expect("replacement");
    assert_eq!(after, [Mark::Open; 2], "replacement gets a clean journal");
    check_finish(&mut store);
}

fn check_finish(store: &mut Store) {
    store.finish().expect("finish job");
    assert!(
        !store.unfinished().expect("check job"),
        "finish clears target"
    );
    let author = store.get::<String>("author").expect("load preference");
    assert_eq!(
        author.as_deref(),
        Some("pilot"),
        "finish retains preferences"
    );
}

#[test]
fn refused_journal_batch_cannot_commit_its_preferences_or_intents() {
    let mut store = Store::open(Path::new(":memory:")).expect("create database");
    store.replace(&checkpoint(), false).expect("start job");
    store.set("author", "original").expect("save author");
    let settings = Preferences {
        author: Some("updated".into()),
        ..Preferences::default()
    };
    let invalid = [(0, Mark::Pending), (2, Mark::Matched)];
    assert!(store.apply(&invalid, &settings).is_err(), "invalid index");
    let (_, marks) = store.load().expect("load job").expect("target");
    assert_eq!(marks, [Mark::Open; 2], "no partial intent");
    let artist = store.get::<String>("author").expect("read preference");
    assert_eq!(artist.as_deref(), Some("original"), "no partial update");
}

#[test]
fn invalid_index_aborts_the_whole_batch() {
    let mut store = Store::open(Path::new(":memory:")).expect("create database");
    store.replace(&checkpoint(), false).expect("start job");
    store.record(&[(0, Mark::Accepted)]).expect("save progress");
    let changes = [(0, Mark::Open), (2, Mark::Matched)];
    assert!(store.record(&changes).is_err(), "reject an unknown target");
    let (_, marks) = store.load().expect("load job").expect("saved target");
    assert_eq!(
        marks,
        [Mark::Accepted, Mark::Open],
        "keep committed progress"
    );
}

#[test]
fn dense_batch_does_not_write_one_sql_row_per_pixel() {
    let mut store = Store::open(Path::new(":memory:")).expect("create database");
    let mut saved = checkpoint();
    saved.pixels.resize(4097, FIRST);
    store.replace(&saved, false).expect("start job");
    let changes: Vec<_> = (0..4097).map(|index| (index, Mark::Matched)).collect();
    let prior = store.0.total_changes();
    store.record(&changes).expect("persist matching pixels");
    let writes = store.0.total_changes().saturating_sub(prior);
    assert!(writes < 16, "expected page-sized writes, observed {writes}");
    let (_, marks) = store.load().expect("load job").expect("saved target");
    assert_eq!(marks, vec![Mark::Matched; 4097], "include the final pixel");
}

#[test]
fn partial_page_updates_keep_retry_budgets_across_restart() {
    let directory = tempdir().expect("create state directory");
    let path = directory.path().join("state.sqlite3");
    let mut store = Store::open(&path).expect("create database");
    let mut saved = checkpoint();
    saved.pixels.resize(2050, FIRST);
    store.replace(&saved, false).expect("start job");
    let budgets = [(1023, SPENT), (2049, SPENT)];
    store.record(&budgets).expect("save budgets");
    let changes = [
        (1024, Mark::Pending),
        (1022, Mark::Matched),
        (1024, Mark::Accepted),
    ];
    store.record(&changes).expect("update neighboring pixels");
    drop(store);
    let second = Store::open(&path).expect("reopen database");
    let (_, marks) = second.load().expect("load job").expect("saved target");
    assert_eq!(marks[1023], SPENT, "a neighbor must not reset a budget");
    assert_eq!(marks[1024], Mark::Accepted, "apply changes in order");
    assert_eq!(marks[2049], SPENT, "restore the partial page");
}
