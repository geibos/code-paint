use std::sync::Arc;

use anyhow::{Context as _, Result, ensure};
use crossterm::event::{Event, KeyCode as Key, KeyEvent, KeyEventKind, KeyModifiers};
use model::{
    Action, Candidate, Node, Phase, Preview, Queues, Request, Snapshot, Stage, WaitReason,
};
use ratatui::{Terminal, backend::TestBackend, buffer::Cell, style::Color};
use tokio::sync::{mpsc, watch};

use super::{Session, input::State, render};

mod images;
mod network;

struct Operator {
    state: State,
    snapshot: Snapshot,
}

struct Screen {
    text: String,
    colors: Vec<Color>,
}

impl Operator {
    fn new(snapshot: Snapshot) -> Self {
        Self {
            state: State::new(&snapshot),
            snapshot,
        }
    }

    fn press(&mut self, code: Key) -> Option<Action> {
        let event = Event::Key(KeyEvent::new(code, KeyModifiers::NONE));
        self.state.event(&self.snapshot, event)
    }

    fn key(&mut self, letter: char) -> Option<Action> {
        self.press(Key::Char(letter))
    }

    fn enter(&mut self, shortcut: char, text: &str) {
        assert!(self.key(shortcut).is_none());
        let paste = Event::Paste(text.into());
        assert!(self.state.event(&self.snapshot, paste).is_none());
        assert!(self.press(Key::Enter).is_none());
    }

    fn screen(&self, width: u16, height: u16) -> Result<Screen> {
        let mut terminal = Terminal::new(TestBackend::new(width, height))?;
        let _ = terminal.draw(|frame| render::draw(frame, &self.snapshot, &self.state))?;
        let cells = terminal.backend().buffer().content();
        let mut text = String::new();
        for row in cells.chunks(usize::from(width)) {
            text.extend(row.iter().map(Cell::symbol));
            text.push('\n');
        }
        Ok(Screen {
            text,
            colors: cells.iter().map(|cell| cell.fg).collect(),
        })
    }
}

fn placement() -> Candidate {
    Candidate {
        x: 23,
        y: 42,
        matched: 2,
        total: 7,
        cost: 8.0,
    }
}

fn preview() -> Preview {
    let request = Request {
        path: "tree.png".into(),
        ..Request::default()
    };
    let candidates = vec![
        placement(),
        Candidate {
            x: 50,
            cost: 11.5,
            ..placement()
        },
    ];
    Preview {
        request,
        width: 3,
        height: 4,
        candidates,
        heat_known: true,
    }
}

fn live() -> Snapshot {
    Snapshot {
        coordinator: true,
        phase: Phase::Ready,
        author: "Artist".into(),
        endpoint: "localhost".into(),
        synced: true,
        preview: Some(Arc::new(preview())),
        preview_modes: vec![model::PaintMode::Defend],
        ..Snapshot::default()
    }
}

fn dry() -> Snapshot {
    let mut snapshot = live();
    snapshot.dry_run = true;
    if let Some(preview) = snapshot.preview.as_mut() {
        Arc::make_mut(preview).request.dry_run = true;
    }
    snapshot
}

#[test]
fn live_cannot_start_by_enter_or_confirm_a_changed_target() {
    let mut user = Operator::new(live());
    assert!(user.press(Key::Enter).is_none());
    assert!(user.key('s').is_none());
    assert!(user.press(Key::Enter).is_none());
    assert!(user.key('y').is_none());
    assert!(user.key('s').is_none());
    user.snapshot = live();
    user.state.sync(&user.snapshot);
    assert!(user.key('y').is_none());
    assert!(user.key('s').is_none());
    assert!(matches!(
        user.key('y'),
        Some(Action::Start {
            candidate: 0,
            confirmed: true,
            replace: false
        })
    ));
}

#[test]
fn yes_does_not_authorize_recovery_or_replacement() {
    for (status, replace) in [("Resume: tree", false), ("New", true)] {
        let snapshot = Snapshot {
            resumable: true,
            yes: true,
            status: status.into(),
            ..live()
        };
        let mut user = Operator::new(snapshot);
        assert!(user.key('s').is_none());
        assert!(
            matches!(user.key('y'),Some(Action::Start{confirmed:true,replace:overwrite,..}) if overwrite==replace)
        );
    }
}

#[test]
fn yes_only_bypasses_first_explicit_start_for_unchanged_target() {
    let snapshot = Snapshot {
        yes: true,
        ..live()
    };
    let mut first = Operator::new(snapshot);
    assert!(matches!(
        first.key('s'),
        Some(Action::Start {
            candidate: 0,
            confirmed: false,
            replace: false,
        })
    ));
}

#[test]
fn changed_placement_needs_confirmation_even_with_yes() {
    let snapshot = Snapshot {
        yes: true,
        ..live()
    };
    let mut changed = Operator::new(snapshot);
    assert!(changed.press(Key::Right).is_none());
    assert!(changed.key('s').is_none());
    assert!(matches!(
        changed.key('y'),
        Some(Action::Start {
            candidate: 1,
            confirmed: true,
            ..
        })
    ));
}

#[test]
fn dry_only_prepares_without_live_and_keeps_zero_coordinates() {
    let snapshot = Snapshot {
        coordinator: true,
        dry_only: true,
        ..Snapshot::default()
    };
    let mut user = Operator::new(snapshot);
    user.enter('i', "some file.png");
    assert!(user.key('d').is_none());
    user.enter('w', "10");
    user.enter('h', "7");
    user.enter('p', "0,0");
    assert!(
        matches!(user.press(Key::Enter),Some(Action::Plan {request: draft, mode: model::PaintMode::Defend}) if draft.dry_run
        && draft.width.is_none() && draft.height==Some(7) && draft.position==Some((0,0))
        && draft.path.to_str()==Some("some file.png"))
    );
}

#[test]
fn preview_cancel_and_dry_start_are_distinct() {
    let mut cancel = Operator::new(dry());
    assert!(matches!(
        cancel.press(Key::Esc),
        Some(Action::CancelPreview)
    ));
    let mut user = Operator::new(dry());
    assert!(user.press(Key::Right).is_none());
    assert!(matches!(
        user.key('s'),
        Some(Action::Start {
            candidate: 1,
            replace: false,
            ..
        })
    ));
}

#[test]
fn placements_show_both_costs_without_a_comparison_mode() -> Result<()> {
    for (width, height) in [(50, 15), (140, 40)] {
        let mut user = Operator::new(dry());
        let screen = user.screen(width, height)?.text;
        ensure!(screen.contains("Dry Run") && screen.contains("5 left"));
        ensure!(screen.contains("tree.png") && screen.contains("Artist"));
        for (position, cost) in [("23,42", "8.0"), ("50,42", "11.5")] {
            ensure!(
                screen
                    .lines()
                    .any(|row| row.contains(position) && row.contains(cost))
            );
        }
        ensure!(!screen.contains('▀') && !screen.contains("Compare"));
        ensure!(user.key('b').is_none());
        ensure!(user.screen(width, height)?.text == screen);
    }
    let mut help = Operator::new(running());
    ensure!(help.key('?').is_none());
    ensure!(!help.screen(80, 24)?.text.contains("b compare"));
    Ok(())
}

#[test]
fn restored_job_does_not_require_or_display_new_author() -> Result<()> {
    let snapshot = Snapshot {
        resumable: true,
        status: "Resume: review board · author OldName".into(),
        author: String::new(),
        ..live()
    };
    let mut user = Operator::new(snapshot);
    ensure!(user.key('s').is_none());
    let text = user.screen(80, 24)?.text;
    ensure!(text.contains("OldName") && !text.contains("Not set"));
    ensure!(matches!(
        user.key('y'),
        Some(Action::Start {
            confirmed: true,
            replace: false,
            ..
        })
    ));
    Ok(())
}

#[test]
fn worker_and_leader_conflict_block_job_commands() {
    for coordinator in [false, true] {
        let snapshot = Snapshot {
            coordinator,
            phase: Phase::Conflict,
            ..live()
        };
        let mut user = Operator::new(snapshot);
        for command in "onrpxtsy".chars() {
            assert!(user.key(command).is_none());
        }
        assert_eq!(matches!(user.key('j'), Some(Action::Join)), coordinator);
        assert!(matches!(user.key('q'), Some(Action::Quit)));
    }
}

#[test]
fn failed_start_leaves_an_escape_route_to_settings() {
    let mut user = Operator::new(dry());
    assert!(matches!(user.key('s'), Some(Action::Start { .. })));
    user.snapshot.status = "Canvas is closed".into();
    user.state.sync(&user.snapshot);
    assert!(matches!(user.key('e'), Some(Action::CancelPreview)));
}

fn running() -> Snapshot {
    Snapshot {
        coordinator: true,
        phase: Phase::Running,
        total: 10,
        passed: 7,
        on_board: 3,
        unresolved: 2,
        dry_run: true,
        ..Snapshot::default()
    }
}

#[test]
fn controller_keys_respect_phase_boundaries() {
    let mut user = Operator::new(running());
    assert!(matches!(user.key('p'), Some(Action::Pause)));
    assert!(matches!(user.key('x'), Some(Action::Stop)));
    assert!(user.key('r').is_none());
    user.snapshot.phase = Phase::Stopped;
    user.state.sync(&user.snapshot);
    assert!(matches!(user.key('r'), Some(Action::Resume)));
}

#[test]
fn finish_is_explicit_and_retry_requires_unresolved_pixels() {
    let mut user = Operator::new(Snapshot {
        coordinator: true,
        phase: Phase::Finished,
        dry_run: true,
        ..Snapshot::default()
    });
    assert!(user.key('t').is_none());
    user.snapshot.unresolved = 3;
    assert!(matches!(user.key('t'), Some(Action::Retry)));
    assert!(user.key('f').is_none());
    assert!(user.press(Key::Enter).is_none());
    assert!(user.key('f').is_none());
    assert!(matches!(user.key('y'), Some(Action::Finish)));
}

#[test]
fn live_retry_requires_manual_consent_even_with_yes() -> Result<()> {
    let mut user = Operator::new(finished_live());
    for cancel in [Key::Esc, Key::Enter] {
        ensure!(user.key('t').is_none());
        let screen = user.screen(50, 15)?.text;
        ensure!(screen.contains("tree.png") && screen.contains("Painter"));
        ensure!(screen.contains("2 unresolved") && screen.contains("Live"));
        ensure!(user.press(cancel).is_none());
        ensure!(user.key('y').is_none());
    }
    ensure!(user.key('t').is_none());
    ensure!(matches!(user.key('y'), Some(Action::Retry)));
    Ok(())
}

fn finished_live() -> Snapshot {
    Snapshot {
        job: "tree.png · 3×4 at 23,42 · Progressive · Painter".into(),
        saved_destination: "Live · localhost".into(),
        author: "NextName".into(),
        endpoint: "localhost".into(),
        dry_run: false,
        yes: true,
        resumable: true,
        phase: Phase::Finished,
        ..running()
    }
}

#[test]
fn changed_checkpoint_or_retry_count_invalidates_the_prompt() {
    for command in ['t', 'f'] {
        let mut user = Operator::new(finished_live());
        assert!(user.key(command).is_none());
        user.snapshot.unresolved = 1;
        user.state.sync(&user.snapshot);
        user.snapshot.unresolved = 2;
        user.state.sync(&user.snapshot);
        assert!(user.key('y').is_none());
        assert!(user.key(command).is_none());
        user.snapshot.job = "replacement.jpg".into();
        assert!(user.key('y').is_none());
    }
}

#[test]
fn changed_job_during_poll_cannot_be_retried_or_deleted() {
    for command in ['t', 'f'] {
        let (sender, view) = watch::channel(finished_live());
        let (commands, mut received) = mpsc::channel(2);
        let mut session = Session::new(view, commands);
        assert!(!session.dispatch(event(Key::Char(command))));
        sender.send_modify(|active| active.job = "replacement.jpg".into());
        assert!(!session.dispatch(event(Key::Char('y'))));
        assert!(received.try_recv().is_err());
    }
}

#[test]
fn finish_distinguishes_outstanding_from_unresolved() -> Result<()> {
    let snapshot = Snapshot {
        phase: Phase::Stopped,
        unresolved: 0,
        dry_run: true,
        dry_only: true,
        endpoint: "Offline simulation".into(),
        ..finished_live()
    };
    let mut user = Operator::new(snapshot);
    ensure!(user.key('f').is_none());
    let text = user.screen(50, 15)?.text;
    ensure!(text.contains("tree.png") && text.contains("Painter"));
    ensure!(text.contains("3 remaining") && text.contains("7/10"));
    ensure!(text.contains("Live") && text.contains("Resume"));
    ensure!(text.contains("Live · localhost") && !text.contains("Offline simulation"));
    ensure!(user.press(Key::Esc).is_none());
    ensure!(user.key('y').is_none());
    Ok(())
}

#[test]
fn browse_cancel_and_typed_path_do_not_start_work() -> Result<()> {
    let mut user = Operator::new(Snapshot {
        coordinator: true,
        ..Snapshot::default()
    });
    ensure!(user.key('o').is_none());
    ensure!(user.screen(80, 24)?.text.contains("PNG / JPEG"));
    ensure!(user.press(Key::Esc).is_none());
    ensure!(user.screen(80, 24)?.text.contains("Event log"));
    ensure!(user.key('o').is_none());
    user.enter('i', "file name.jpg");
    ensure!(user.screen(80, 24)?.text.contains("file name.jpg"));
    ensure!(
        matches!(user.press(Key::Enter),Some(Action::Plan {request: draft, ..}) if draft.path.to_str()==Some("file name.jpg"))
    );
    Ok(())
}

#[test]
fn worker_hides_canvas_and_blocks_new_jobs() -> Result<()> {
    let mut user = Operator::new(Snapshot {
        status: "Searching for coordinator".into(),
        ..Snapshot::default()
    });
    ensure!(user.key('o').is_none());
    let text = user.screen(90, 26)?.text;
    ensure!(text.contains("Worker") && text.contains("Searching for coordinator"));
    ensure!(!text.contains("Canvas") && !text.contains("Open image"));
    Ok(())
}

fn computing() -> Node {
    Node {
        name: "local".into(),
        connected: true,
        busy: true,
        job_active: true,
        cpu_hps: 12.5,
        gpu_hps: 37.5,
        utilization: 0.75,
        inflight: 2,
        reserve_ms: 1250,
        active_rate: 98_765.0,
        ..Node::default()
    }
}

fn next_node() -> Node {
    let mut waiting = Node {
        name: "next".into(),
        busy: false,
        inflight: 1,
        reserve_ms: 12_000,
        wait_reason: WaitReason::Scheduler,
        ..computing()
    };
    waiting.profile.cpu_hps = 900.0;
    waiting
}

fn cluster() -> Snapshot {
    let idle = Node {
        name: "free".into(),
        connected: true,
        ..Node::default()
    };
    let offline = Node {
        name: "lost".into(),
        connected: false,
        ..computing()
    };
    let mut snapshot = running();
    snapshot.nodes = vec![computing(), next_node(), idle, offline];
    snapshot
}

#[test]
fn telemetry_worker_keeps_running_between_batches_and_shows_local_averages() -> Result<()> {
    let mut user = Operator::new(Snapshot {
        nodes: vec![computing(), computing()],
        ..Snapshot::default()
    });
    for (busy, inflight, state, slots) in [(true, 4, "busy", "4/4"), (false, 0, "waiting", "0/4")] {
        let local = user.snapshot.nodes.first_mut().context("local node")?;
        local.busy = busy;
        local.inflight = inflight;
        let text = user.screen(50, 15)?.text;
        let title = text.lines().next().context("title")?;
        ensure!(title.contains("Running"), "{text}");
        for field in [state, slots, "75%", "CPU 12.5", "GPU 37.5 H/s"] {
            ensure!(text.contains(field), "{text}");
        }
    }
    let local = user.snapshot.nodes.first_mut().context("local node")?;
    local.job_active = false;
    let idle = user.screen(50, 15)?.text;
    ensure!(idle.contains("Idle") && idle.contains("idle"), "{idle}");
    Ok(())
}

#[test]
fn telemetry_never_substitutes_calibration_or_rounds_partial_activity_to_an_endpoint() -> Result<()>
{
    let mut local = computing();
    local.cpu_hps = 0.0;
    local.gpu_hps = 0.0;
    local.profile.cpu_hps = 900.0;
    let mut user = Operator::new(Snapshot {
        nodes: vec![local],
        ..Snapshot::default()
    });
    for (fraction, active) in [(0.003, "<1%"), (0.998, ">99%"), (1.0, "100%")] {
        let node = user.snapshot.nodes.first_mut().context("local node")?;
        node.utilization = fraction;
        let text = user.screen(50, 15)?.text;
        ensure!(text.contains(active) && text.contains("busy"), "{text}");
        ensure!(
            text.contains("CPU 0.0") && text.contains("GPU 0.0 H/s"),
            "{text}"
        );
    }
    Ok(())
}

#[test]
fn telemetry_node_rows_keep_state_rates_active_time_and_slots_after_resize() -> Result<()> {
    let mut user = Operator::new(cluster());
    ensure!(user.key('3').is_none());
    for (width, height) in [(50, 15), (140, 46)] {
        let text = user.screen(width, height)?.text;
        let row = |name: &str| text.lines().find(|line| line.contains(name));
        ensure!(text.contains("Active") && text.contains("Slots"), "{text}");
        let local = row("local").context("busy node")?;
        ensure!(local.contains("busy") && local.contains("2/4"), "{text}");
        let next = row("next").context("waiting node")?;
        for field in ["waiting", "1/4", "75%", "12.5", "37.5"] {
            ensure!(next.contains(field), "{text}");
        }
        let idle = row("free").context("idle node")?;
        ensure!(idle.contains("idle") && idle.contains("0/4"), "{text}");
        let lost = row("lost").context("offline node")?;
        ensure!(lost.contains("offline") && !lost.contains("2/4"), "{text}");
        ensure!(!lost.contains("75%") && !lost.contains("12.5"), "{text}");
        ensure!(!lost.contains("~1250ms") && !idle.contains('~'), "{text}");
    }
    Ok(())
}

#[test]
fn telemetry_selected_node_keeps_reserve_and_wait_cause_when_columns_collapse() -> Result<()> {
    let mut user = Operator::new(cluster());
    ensure!(user.key('3').is_none());
    ensure!(user.screen(50, 15)?.text.contains("~1250ms"));
    ensure!(user.press(Key::Down).is_none());
    for (width, height) in [(50, 15), (78, 24), (140, 46)] {
        let text = user.screen(width, height)?.text;
        let waiting = text.lines().find(|line| line.contains("~12000ms"));
        ensure!(
            waiting.is_some_and(|line| line.contains("scheduler")),
            "{text}"
        );
    }
    Ok(())
}

#[test]
fn telemetry_worker_identifies_each_waiting_stage() -> Result<()> {
    for (reason, label) in [
        (WaitReason::Pricing, "pricing"),
        (WaitReason::Scheduler, "scheduler"),
        (WaitReason::Compute, "compute"),
        (WaitReason::Verify, "verify"),
        (WaitReason::Journal, "journal"),
        (WaitReason::Publish, "publish"),
        (WaitReason::Sync, "sync"),
        (WaitReason::Tail, "tail"),
    ] {
        let user = waiting_worker(reason);
        for (width, height) in [(50, 15), (78, 24)] {
            let text = user.screen(width, height)?.text;
            ensure!(text.contains(&format!("Wait: {label}")), "{text}");
            ensure!(text.contains("Reserve ~0ms"), "{text}");
            ensure!(text.contains("0/4") && !text.contains("Pricing "), "{text}");
        }
    }
    Ok(())
}

fn waiting_worker(wait_reason: WaitReason) -> Operator {
    worker(Node {
        wait_reason,
        inflight: 0,
        reserve_ms: 0,
        ..next_node()
    })
}

fn worker(local: Node) -> Operator {
    Operator::new(Snapshot {
        nodes: vec![local],
        ..Snapshot::default()
    })
}

#[test]
fn telemetry_worker_distinguishes_busy_and_lost_contact_from_waiting() -> Result<()> {
    let mut user = worker(Node {
        busy: true,
        inflight: 4,
        ..next_node()
    });
    let active = user.screen(78, 24)?.text;
    ensure!(
        active.contains("Reserve ~12000ms") && !active.contains("Wait:"),
        "{active}"
    );
    let local = user.snapshot.nodes.first_mut().context("local node")?;
    local.connected = false;
    let offline = user.screen(50, 15)?.text;
    ensure!(
        offline.contains("offline") && !offline.contains("~12000ms"),
        "{offline}"
    );
    Ok(())
}

fn loaded_cluster() -> Operator {
    let mut snapshot = cluster();
    let stage = |used, limit| Stage { used, limit };
    snapshot.queues = Queues {
        pricing: stage(13, 16),
        ready: stage(3210, 4096),
        computing: stage(2020, 2048),
        verify: stage(1010, 1024),
        journal: stage(200, 256),
        publish: stage(512, 512),
        reason: WaitReason::Publish,
    };
    Operator::new(snapshot)
}

#[test]
fn pass_paints_do_not_classify_checkpoint_receipts_without_a_pass() -> Result<()> {
    let user = Operator::new(Snapshot {
        phase: Phase::Idle,
        resumable: true,
        accepted: 27,
        ..running()
    });
    let text = user.screen(50, 15)?.text;
    ensure!(text.contains("Accepted 27"), "{text}");
    ensure!(!text.contains("Pass OK:"), "{text}");
    Ok(())
}

#[test]
fn pass_paints_keep_both_lanes_visible_without_displacing_job_fields() -> Result<()> {
    let mut user = loaded_cluster();
    user.snapshot.accepted = 123;
    user.snapshot.pass_paints = Some(model::PaintLanes {
        initial: 45,
        rework: 67,
    });
    for (width, height) in [(50, 15), (78, 24), (120, 24)] {
        let text = user.screen(width, height)?.text;
        ensure!(text.contains("Pass OK: Initial 45  Rework 67"), "{text}");
        ensure!(text.contains("Accepted 123  Elapsed 00:00:00"), "{text}");
        ensure!(text.contains("Passed 7/10  Skipped 0"), "{text}");
        ensure!(text.contains("Limit: publish"), "{text}");
    }
    Ok(())
}

#[test]
fn pass_paints_fit_large_counts_and_expand_with_the_unpriced_queues() -> Result<()> {
    let mut user = loaded_cluster();
    user.snapshot.pass_paints = Some(model::PaintLanes {
        initial: 12_345_678,
        rework: 987_654_321,
    });
    user.snapshot.unpriced = model::PaintLanes {
        initial: 4321,
        rework: 765,
    };
    let grid = user.screen(78, 24)?.text;
    ensure!(grid.contains("Pass OK: I 12345678  R 987654321"), "{grid}");
    ensure!(user.key('z').is_none());
    let text = user.screen(50, 15)?.text;
    ensure!(text.contains("Unpriced I:4321 R:765"), "{text}");
    ensure!(
        text.contains("Publish 512/512") && text.contains("~1250ms"),
        "{text}"
    );
    Ok(())
}

#[test]
fn telemetry_coordinator_fits_stage_limits_and_local_reserve_on_the_main_screen() -> Result<()> {
    let user = loaded_cluster();
    for (width, height) in [(50, 15), (120, 24), (140, 46)] {
        let text = user.screen(width, height)?.text;
        for field in [
            "Pricing 13/16",
            "Ready 3210/4096",
            "Compute 2020/2048",
            "Verify 1010/1024",
            "Journal 200/256",
            "Publish 512/512",
            "Limit: publish",
            "~1250ms",
            "2/4",
        ] {
            ensure!(text.contains(field), "missing {field}: {text}");
        }
    }
    Ok(())
}

#[test]
fn telemetry_expanding_job_restores_limits_without_clipping_the_last_stage() -> Result<()> {
    let mut user = loaded_cluster();
    ensure!(user.key('z').is_none());
    for (width, height) in [(50, 15), (78, 24)] {
        let text = user.screen(width, height)?.text;
        ensure!(text.contains("z Expand"), "{text}");
        let last = text.lines().find(|line| line.contains("Publish 512/512"));
        ensure!(
            last.is_some_and(|line| line.ends_with('│') && line.contains("Journal 200/256")),
            "{text}"
        );
        ensure!(text.contains("Ready 3210/4096"), "{text}");
    }
    Ok(())
}

fn stalled_cluster(reason: WaitReason) -> Result<Operator> {
    let mut user = loaded_cluster();
    user.snapshot.queues.reason = reason;
    user.snapshot.queues.publish.used = 0;
    let local = user.snapshot.nodes.first_mut().context("local node")?;
    local.busy = false;
    local.inflight = 0;
    local.reserve_ms = 0;
    local.wait_reason = reason;
    Ok(user)
}

#[test]
fn telemetry_busy_executors_do_not_blame_the_empty_verify_queue() -> Result<()> {
    let mut user = stalled_cluster(WaitReason::Compute)?;
    let queues = &mut user.snapshot.queues;
    queues.computing.used = queues.computing.limit;
    queues.verify.used = 0;
    let text = user.screen(120, 24)?.text;
    for field in ["Limit: compute", "Compute 2048/2048", "Verify 0/1024"] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    let local = text
        .lines()
        .find(|line| line.contains("local"))
        .context("local row")?;
    ensure!(
        local.contains("waiting") && local.contains("compute"),
        "{text}"
    );
    Ok(())
}

#[test]
fn telemetry_full_verification_queue_leaves_zero_compute_capacity_not_unknown() -> Result<()> {
    let mut user = stalled_cluster(WaitReason::Verify)?;
    let queues = &mut user.snapshot.queues;
    queues.computing = Stage::default();
    queues.verify.used = queues.verify.limit;
    for (width, height) in [(50, 15), (120, 24)] {
        let text = user.screen(width, height)?.text;
        for field in [
            "Limit: verify",
            "waiting",
            "0/4",
            "Compute 0/0",
            "Verify 1024/1024",
        ] {
            ensure!(text.contains(field), "missing {field}: {text}");
        }
    }
    Ok(())
}

#[test]
fn telemetry_short_dashboard_keeps_all_six_counts() -> Result<()> {
    let medium = loaded_cluster().screen(78, 24)?.text;
    for field in [
        "Pricing 13",
        "Ready 3210",
        "Compute 2020",
        "Verify 1010",
        "Journal 200",
        "Publish 512",
    ] {
        ensure!(medium.contains(field), "missing {field}: {medium}");
    }
    Ok(())
}

#[test]
fn telemetry_cluster_uses_connected_rolling_rates_even_when_waiting() -> Result<()> {
    let text = Operator::new(cluster()).screen(80, 24)?.text;
    ensure!(
        text.contains("Avg 100.0 H/s") && text.contains("Cal. 900.0 H/s"),
        "{text}"
    );
    ensure!(
        text.contains("CPU 25.0") && text.contains("GPU 75.0 H/s"),
        "{text}"
    );
    Ok(())
}

#[test]
fn compact_live_review_names_the_choice_and_defaults_to_no() -> Result<()> {
    let mut user = Operator::new(live());
    ensure!(user.press(Key::Down).is_none());
    for cancel in [Key::Enter, Key::Esc] {
        ensure!(user.key('s').is_none());
        let prompt = user.screen(50, 15)?;
        ensure!(prompt.text.contains("Artist") && prompt.text.contains("localhost"));
        ensure!(prompt.text.contains("› 50,42") && prompt.text.contains("11.5"));
        ensure!(prompt.text.contains("y Start Live") && prompt.text.contains("Esc No"));
        ensure!(prompt.colors.contains(&Color::Rgb(243, 139, 168)));
        ensure!(user.press(cancel).is_none());
        ensure!(user.key('y').is_none());
    }
    ensure!(user.key('s').is_none());
    let start = user.key('y');
    ensure!(matches!(start, Some(Action::Start { candidate: 1, .. })));
    Ok(())
}

#[test]
fn periodic_read_is_visible_without_reporting_a_stale_board() -> Result<()> {
    let mut view = running();
    view.synced = true;
    view.sync_detail = "timer: read".into();
    let screen = Operator::new(view).screen(160, 46)?;
    ensure!(screen.text.contains("Synced · timer: read"), "background");
    ensure!(!screen.text.contains("On board 30% stale"), "live board");
    Ok(())
}

#[test]
fn board_refresh_names_the_trigger_and_stage() -> Result<()> {
    let mut view = live();
    view.preview = None;
    view.synced = false;
    view.phase = Phase::Running;
    view.sync_detail = "timer: drain".into();
    view.refreshes = 12;
    let screen = Operator::new(view).screen(160, 46)?;
    ensure!(screen.text.contains("timer: drain"), "missing sync cause");
    ensure!(screen.text.contains("Reads 12"), "missing snapshot count");
    Ok(())
}

#[test]
fn wide_dashboard_draws_both_minute_graphs_to_the_right_border() -> Result<()> {
    let mut snapshot = running();
    snapshot.compute_history = vec![3; 60];
    snapshot.accepted_history = vec![1; 60];
    let screen = Operator::new(snapshot).screen(280, 35)?;
    let lines = screen.text.lines();
    let plots = lines
        .clone()
        .zip(lines.skip(1))
        .filter(|(_, axis)| axis.contains("-60s"));
    ensure!(plots.clone().count() == 2);
    for (bars, axis) in plots {
        ensure!(axis.contains("-30s") && axis.contains("now"));
        let (_, plot) = bars
            .strip_suffix('│')
            .and_then(|line| line.rsplit_once('│'))
            .context("missing plot")?;
        ensure!(plot.chars().count() > 120 && plot.chars().all(|symbol| symbol == '█'));
    }
    Ok(())
}

fn chart(user: &Operator, width: u16) -> Result<String> {
    let text = user.screen(width, 15)?.text;
    let bars = text
        .lines()
        .rev()
        .find_map(|row| row.strip_prefix('│')?.strip_suffix('│'));
    bars.map(str::to_owned).context("missing graph row")
}

#[test]
fn minute_axis_keeps_partial_history_on_the_right_and_drops_old_samples() -> Result<()> {
    let mut user = Operator::new(running());
    ensure!(user.key('2').is_none());
    ensure!(user.key('z').is_none());
    ensure!(user.screen(122, 15)?.text.contains("Waiting for samples"));
    user.snapshot.compute_history = vec![0; 60];
    ensure!(chart(&user, 122)?.trim().is_empty());
    user.snapshot.compute_history = vec![4, 0, 4];
    ensure!(chart(&user, 122)? == format!("{}██  ██", " ".repeat(114)));
    user.snapshot.compute_history = vec![u64::MAX];
    user.snapshot.compute_history.extend([1; 60]);
    ensure!(chart(&user, 122)? == "█".repeat(120));
    Ok(())
}

#[test]
fn narrow_minute_graph_keeps_peaks_and_small_nonzero_latest_sample() -> Result<()> {
    let mut user = Operator::new(running());
    ensure!(user.key('5').is_none());
    // Forty-eight columns: seconds 3 and 4 share the fourth column.
    user.snapshot.accepted_history = (0..60)
        .map(|index| match index {
            3 => u64::MAX,
            59 => 1,
            _ => 0,
        })
        .collect();
    ensure!(chart(&user, 50)? == format!("   █{}▁", " ".repeat(43)));
    Ok(())
}

#[test]
fn rates_and_latency_are_visible_without_expanding_panels() -> Result<()> {
    let mut snapshot = running();
    snapshot.compute_history = vec![2, 6, 3];
    snapshot.accepted_history = vec![1, 2, 0];
    snapshot.lan_ms = [1.0, 3.0, 5.0];
    snapshot.rtt_ms = [10.0, 20.0, 42.0];
    snapshot.accepted_ps = 1.5;
    snapshot.logs.push("Recovered connection".into());
    let screen = Operator::new(snapshot).screen(100, 28)?;
    ensure!(screen.text.contains("1.0 / 3.0 / 5.0"));
    ensure!(screen.text.contains("10.0 / 20.0 / 42.0"));
    ensure!(screen.text.contains("Simulated 1.50 px/s"));
    ensure!(screen.text.contains("Recovered connection") && screen.text.contains('█'));
    Ok(())
}

#[test]
fn ready_does_not_turn_nickname_text_into_live_shortcuts() {
    for skip in [false, true] {
        let mut user = Operator::new(Snapshot {
            yes: skip,
            phase: Phase::Preparing,
            preview: None,
            ..live()
        });
        assert!(user.key('n').is_none());
        user.snapshot = Snapshot {
            yes: skip,
            ..live()
        };
        user.state.sync(&user.snapshot);
        assert!(user.key('s').is_none());
        assert!(user.key('y').is_none());
        assert!(matches!(user.press(Key::Enter),Some(Action::SetName(name)) if name=="Artistsy"));
    }
}

#[test]
fn explicit_name_change_must_reach_engine_before_start() {
    let mut user = Operator::new(Snapshot {
        yes: true,
        ..live()
    });
    assert!(user.key('n').is_none());
    assert!(user.key('a').is_none());
    assert!(matches!(user.press(Key::Enter), Some(Action::SetName(_))));
    assert!(user.key('s').is_none());
    assert!(user.key('y').is_none());
    user.snapshot.author = "Artista".into();
    user.state.sync(&user.snapshot);
    assert!(user.key('s').is_none());
    assert!(matches!(
        user.key('y'),
        Some(Action::Start {
            confirmed: true,
            ..
        })
    ));
}

fn event(code: Key) -> Event {
    Event::Key(KeyEvent::new(code, KeyModifiers::NONE))
}

#[test]
fn full_queue_keeps_preview_cancellation_retryable() {
    for cancel in [Key::Esc, Key::Char('e')] {
        let (_sender, view) = watch::channel(live());
        let (commands, mut received) = mpsc::channel(1);
        assert!(commands.try_send(Action::Calibrate).is_ok());
        let mut session = Session::new(view, commands);
        assert!(!session.dispatch(event(cancel)));
        assert!(matches!(received.try_recv(), Ok(Action::Calibrate)));
        session.state.sync(&session.snapshot);
        assert!(!session.dispatch(event(cancel)));
        assert!(matches!(received.try_recv(), Ok(Action::CancelPreview)));
    }
}

#[test]
fn tiny_terminal_does_not_interpret_typing_as_quit() {
    let (_sender, view) = watch::channel(live());
    let (commands, mut received) = mpsc::channel(2);
    let mut session = Session::new(view, commands);
    assert!(!session.dispatch(event(Key::Char('n'))));
    session.small = true;
    assert!(!session.dispatch(event(Key::Char('q'))));
    let mut quit = KeyEvent::new(Key::Char('c'), KeyModifiers::CONTROL);
    quit.kind = KeyEventKind::Release;
    assert!(!session.dispatch(Event::Key(quit)));
    quit.kind = KeyEventKind::Press;
    assert!(session.dispatch(Event::Key(quit)));
    assert!(matches!(received.try_recv(), Ok(Action::Quit)));
}

#[test]
fn author_change_during_poll_invalidates_approval() {
    let (sender, view) = watch::channel(live());
    let (commands, mut received) = mpsc::channel(1);
    let mut session = Session::new(view, commands);
    assert!(!session.dispatch(event(Key::Char('s'))));
    sender.send_modify(|snapshot| snapshot.author = "Different".into());
    assert!(!session.dispatch(event(Key::Char('y'))));
    assert!(received.try_recv().is_err());
}

#[test]
fn new_target_during_poll_cannot_use_the_previous_previews_yes() {
    let snapshot = Snapshot {
        yes: true,
        ..live()
    };
    let (sender, view) = watch::channel(snapshot);
    let (commands, mut received) = mpsc::channel(1);
    let mut session = Session::new(view, commands);
    sender.send_modify(|active| active.preview = live().preview);
    assert!(!session.dispatch(event(Key::Char('s'))));
    assert!(received.try_recv().is_err());
}

#[test]
fn stale_or_disabled_confirmation_must_be_reopened() {
    let mut user = Operator::new(live());
    assert!(user.key('s').is_none());
    user.snapshot.author = "Other".into();
    user.state.sync(&user.snapshot);
    assert!(user.key('y').is_none());
    assert!(user.key('s').is_none());
    user.snapshot.dry_only = true;
    user.state.sync(&user.snapshot);
    user.snapshot.dry_only = false;
    user.state.sync(&user.snapshot);
    assert!(user.key('y').is_none());
}

#[test]
fn compact_resize_preserves_distinct_progress_and_stale_board() -> Result<()> {
    let user = Operator::new(running());
    for (width, height) in [(80, 24), (54, 17), (136, 40)] {
        let text = user.screen(width, height)?.text;
        ensure!(text.contains("70%") && text.contains("30%"), "{text}");
        ensure!(
            text.contains("stale") && text.contains("Unresolved 2"),
            "{text}"
        );
        ensure!(text.contains("Dry Run") && text.contains("ETA --"));
    }
    Ok(())
}
