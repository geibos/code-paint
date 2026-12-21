use anyhow::{Result, ensure};
use crossterm::event::KeyCode as Key;
use model::{Action, ImageControl, ImageState, ImageStatus, PaintMode, Phase, Snapshot};
use tokio::sync::{mpsc, watch};

use super::{Operator, Session, event, live, running};

fn active() -> Snapshot {
    Snapshot {
        generation: 9,
        synced: true,
        author: "NextName".into(),
        locked_author: "Artist".into(),
        awake: true,
        images: pictures(),
        ..running()
    }
}

fn pictures() -> Vec<ImageStatus> {
    vec![
        ImageStatus {
            name: "tree.png".into(),
            state: ImageState::Defending,
            total: 7,
            matching: 2,
            unresolved: 1,
            ..ImageStatus::default()
        },
        ImageStatus {
            name: "cloud.jpg".into(),
            mode: PaintMode::Repair,
            state: ImageState::Paused,
            total: 3,
            matching: 1,
            ..ImageStatus::default()
        },
    ]
}

fn addition() -> Snapshot {
    Snapshot {
        adding: true,
        yes: true,
        resumable: true,
        preview_id: 17,
        preview: live().preview,
        preview_modes: vec![PaintMode::Once],
        dry_run: false,
        endpoint: "localhost".into(),
        ..active()
    }
}

#[test]
fn active_settings_lock_destination_but_not_image_mode() -> Result<()> {
    let modes = [PaintMode::Defend, PaintMode::Once, PaintMode::Repair];
    for (presses, expected) in modes.into_iter().enumerate() {
        let mut user = Operator::new(active());
        user.enter('i', "new.png");
        ensure!(user.key('d').is_none() && user.key('n').is_none());
        let settings = user.screen(50, 15)?.text;
        for field in ["locked", "Artist", "Dry Run", "Defend"] {
            ensure!(settings.contains(field), "{field}: {settings}");
        }
        for _ in 0..presses {
            ensure!(user.key('m').is_none());
        }
        ensure!(
            matches!(user.press(Key::Enter), Some(Action::Plan { request, mode })
            if request.dry_run && request.path.to_str() == Some("new.png") && mode == expected)
        );
    }
    Ok(())
}

#[test]
fn additions_keep_live_feedback_and_require_explicit_consent() -> Result<()> {
    let mut user = Operator::new(addition());
    ensure!(user.press(Key::Down).is_none());
    ensure!(user.key('s').is_none());
    let text = user.screen(50, 15)?.text;
    for field in ["Artist", "Once", "localhost", "y Add Live", "50,42"] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    ensure!(!text.contains("Replace"));
    user.snapshot.status = "Background read".into();
    user.snapshot.passed = 9;
    user.snapshot.unresolved = 0;
    user.state.sync(&user.snapshot);
    ensure!(matches!(
        user.key('y'),
        Some(Action::Append {
            candidate: 1,
            preview_id: 17
        })
    ));
    Ok(())
}

#[test]
fn polling_rejects_stale_additions_but_not_feedback() -> Result<()> {
    for change in 0..3 {
        let (sender, view) = watch::channel(addition());
        let (commands, mut received) = mpsc::channel(1);
        let mut session = Session::new(view, commands);
        ensure!(!session.dispatch(event(Key::Char('s'))));
        sender.send_modify(|snapshot| match change {
            0 => snapshot.preview_id = 18,
            1 => snapshot.generation = 10,
            _ => snapshot.status = "Publishing".into(),
        });
        ensure!(!session.dispatch(event(Key::Char('y'))));
        if change == 2 {
            ensure!(matches!(received.try_recv(), Ok(Action::Append { .. })));
        } else {
            ensure!(received.try_recv().is_err());
        }
    }
    Ok(())
}

#[test]
fn global_controls_work_while_adding_but_not_while_typing() -> Result<()> {
    let mut user = Operator::new(active());
    ensure!(user.key('i').is_none());
    ensure!(user.key('p').is_none() && user.key('x').is_none());
    ensure!(user.press(Key::Esc).is_none());
    user.snapshot.adding = true;
    user.state.sync(&user.snapshot);
    ensure!(matches!(user.press(Key::Esc), Some(Action::CancelPreview)));
    for key in ['p', 'x'] {
        let mut adding = Operator::new(addition());
        ensure!(adding.key('s').is_none());
        ensure!(matches!(
            (key, adding.key(key)),
            ('p', Some(Action::Pause)) | ('x', Some(Action::Stop))
        ));
        ensure!(adding.key('y').is_none());
    }
    Ok(())
}

#[test]
fn short_job_list_keeps_exact_coverage_and_activity() -> Result<()> {
    let mut user = Operator::new(active());
    ensure!(user.key('j').is_none());
    let text = user.screen(50, 15)?.text;
    for field in ["tree.png", "Defending", "2/7", "cloud.jpg", "Paused", "1/3"] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    Ok(())
}

#[test]
fn controls_target_one_image() -> Result<()> {
    let mut user = Operator::new(active());
    ensure!(user.key('j').is_none());
    ensure!(matches!(
        user.key(' '),
        Some(Action::Image {
            index: 0,
            generation: 9,
            control: ImageControl::Pause
        })
    ));
    ensure!(user.press(Key::Down).is_none());
    ensure!(matches!(
        user.key(' '),
        Some(Action::Image {
            index: 1,
            generation: 9,
            control: ImageControl::Resume
        })
    ));
    Ok(())
}

fn failed_picture(mode: PaintMode) -> Snapshot {
    let mut snapshot = active();
    snapshot.dry_run = false;
    snapshot.yes = true;
    snapshot.endpoint = "localhost".into();
    if let Some(image) = snapshot.images.last_mut() {
        image.mode = mode;
        image.state = ImageState::Incomplete;
        image.unresolved = 2;
    }
    snapshot
}

#[test]
fn retry_requires_explicit_consent_for_one_incomplete_image() -> Result<()> {
    for mode in [PaintMode::Once, PaintMode::Repair] {
        let mut user = Operator::new(failed_picture(mode));
        ensure!(user.key('j').is_none() && user.press(Key::Down).is_none());
        ensure!(user.screen(50, 15)?.text.contains("t Retry"));
        ensure!(user.key('t').is_none());
        check_retry_prompt(&user.screen(50, 15)?.text)?;
        ensure!(user.press(Key::Enter).is_none() && user.key('y').is_none());
        ensure!(user.key('t').is_none());
        ensure!(matches!(
            user.key('y'),
            Some(Action::Image {
                index: 1,
                generation: 9,
                control: ImageControl::Retry
            })
        ));
    }
    Ok(())
}

fn check_retry_prompt(prompt: &str) -> Result<()> {
    for field in [
        "cloud.jpg",
        "2 unresolved",
        "y Retry",
        "Artist",
        "Live",
        "localhost",
    ] {
        ensure!(prompt.contains(field), "{field}: {prompt}");
    }
    Ok(())
}

#[test]
fn retry_excludes_paused_defending_and_resolved_images() -> Result<()> {
    for (mode, state, count) in [
        (PaintMode::Defend, ImageState::Incomplete, 1),
        (PaintMode::Repair, ImageState::Paused, 1),
        (PaintMode::Once, ImageState::Finished, 0),
    ] {
        let mut view = failed_picture(mode);
        if let Some(image) = view.images.last_mut() {
            image.state = state;
            image.unresolved = count;
        }
        let mut user = Operator::new(view);
        ensure!(user.key('j').is_none() && user.press(Key::Down).is_none());
        ensure!(user.key('t').is_none() && user.key('y').is_none());
        ensure!(!user.screen(50, 15)?.text.contains("t Retry"));
    }
    Ok(())
}

#[test]
fn exhausted_repair_can_recheck_colors_without_unresolved_receipts() -> Result<()> {
    let mut view = failed_picture(PaintMode::Repair);
    if let Some(image) = view.images.last_mut() {
        image.unresolved = 0;
    }
    let mut user = Operator::new(view);
    ensure!(user.key('j').is_none() && user.press(Key::Down).is_none());
    ensure!(user.key('t').is_none());
    let prompt = user.screen(50, 15)?.text;
    ensure!(prompt.contains("Recheck missing colors?") && !prompt.contains("0 unresolved"));
    ensure!(matches!(
        user.key('y'),
        Some(Action::Image {
            index: 1,
            control: ImageControl::Retry,
            generation: 9,
        })
    ));
    Ok(())
}

#[test]
fn full_queue_keeps_rejected_addition_cancellable() -> Result<()> {
    let (_sender, view) = watch::channel(addition());
    let (commands, mut received) = mpsc::channel(1);
    ensure!(commands.try_send(Action::Calibrate).is_ok());
    let mut session = Session::new(view, commands);
    ensure!(!session.dispatch(event(Key::Char('s'))));
    ensure!(!session.dispatch(event(Key::Char('y'))));
    ensure!(matches!(received.try_recv(), Ok(Action::Calibrate)));
    ensure!(!session.dispatch(event(Key::Esc)));
    ensure!(matches!(received.try_recv(), Ok(Action::CancelPreview)));
    Ok(())
}

#[test]
fn retry_rechecks_generation_and_eligibility_at_dispatch() -> Result<()> {
    for replaced in [true, false] {
        let (sender, view) = watch::channel(failed_picture(PaintMode::Repair));
        let (commands, mut received) = mpsc::channel(1);
        let mut session = Session::new(view, commands);
        for code in [Key::Char('j'), Key::Down, Key::Char('t')] {
            ensure!(!session.dispatch(event(code)));
        }
        sender.send_modify(|snapshot| {
            if replaced {
                snapshot.generation = 10;
                return;
            }
            if let Some(image) = snapshot.images.last_mut() {
                image.unresolved = 1;
            }
        });
        ensure!(!session.dispatch(event(Key::Char('y'))));
        ensure!(received.try_recv().is_err());
    }
    Ok(())
}

#[test]
fn operator_can_still_stop_while_saving_a_confirmed_image() -> Result<()> {
    let mut user = Operator::new(addition());
    ensure!(user.key('s').is_none());
    ensure!(matches!(user.key('y'), Some(Action::Append { .. })));
    user.snapshot.adding = false;
    user.snapshot.preview = None;
    user.snapshot.phase = Phase::Preparing;
    user.state.sync(&user.snapshot);
    let text = user.screen(50, 15)?.text;
    ensure!(
        text.contains("x Stop") && !text.contains("Esc Cancel"),
        "{text}"
    );
    ensure!(matches!(user.key('x'), Some(Action::Stop)));
    Ok(())
}

#[test]
fn deferred_escape_does_not_cancel_an_accepted_addition() -> Result<()> {
    let mut user = Operator::new(addition());
    ensure!(user.key('s').is_none());
    ensure!(matches!(user.key('y'), Some(Action::Append { .. })));
    ensure!(user.press(Key::Esc).is_none());
    user.snapshot.adding = false;
    user.snapshot.preview = None;
    for phase in [Phase::Paused, Phase::Preparing, Phase::Running] {
        user.snapshot.phase = phase;
        user.state.sync(&user.snapshot);
        ensure!(user.press(Key::Esc).is_none());
    }
    user.snapshot.adding = true;
    user.state.sync(&user.snapshot);
    ensure!(matches!(user.press(Key::Esc), Some(Action::CancelPreview)));
    Ok(())
}

#[test]
fn removal_defaults_to_no() -> Result<()> {
    let mut user = Operator::new(active());
    ensure!(user.key('j').is_none() && user.press(Key::Down).is_none());
    ensure!(user.press(Key::Delete).is_none());
    ensure!(user.press(Key::Enter).is_none());
    ensure!(user.key('y').is_none());
    ensure!(user.press(Key::Delete).is_none());
    let warning = user.screen(50, 15)?.text;
    ensure!(
        warning.contains("cloud.jpg") && warning.contains("y Stop"),
        "{warning}"
    );
    ensure!(matches!(
        user.key('y'),
        Some(Action::Image {
            index: 1,
            generation: 9,
            control: ImageControl::Stop
        })
    ));
    Ok(())
}

#[test]
fn terminal_resize_and_list_changes_revoke_removal_consent() -> Result<()> {
    for resize in [true, false] {
        let mut user = Operator::new(active());
        ensure!(user.key('j').is_none() && user.press(Key::Delete).is_none());
        ensure!(user.screen(50, 15)?.text.contains("y Stop"));
        if resize {
            user.state.suspend_confirmation();
        } else {
            user.snapshot.generation = 10;
            user.state.sync(&user.snapshot);
        }
        ensure!(user.key('y').is_none());
    }
    Ok(())
}

fn saved() -> Snapshot {
    let mut images = pictures();
    images.extend((3..=20).map(|number| ImageStatus {
        name: format!("picture-{number}.png"),
        mode: PaintMode::Once,
        ..ImageStatus::default()
    }));
    Snapshot {
        preview_modes: images.iter().map(|image| image.mode).collect(),
        images,
        resumable: true,
        status: "Resume: saved author Artist".into(),
        locked_author: "Artist".into(),
        ..live()
    }
}

#[test]
fn restoring_requires_review_through_last_image_on_short_terminals() -> Result<()> {
    let mut user = Operator::new(saved());
    ensure!(user.key('s').is_none() && user.key('y').is_none());
    for _ in 1..20 {
        ensure!(user.press(Key::Down).is_none());
    }
    ensure!(user.key('s').is_none());
    let text = user.screen(50, 15)?.text;
    for field in ["picture-20.png", "Once", "y Resume Live", "Artist"] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    ensure!(matches!(
        user.key('y'),
        Some(Action::Start {
            candidate: 0,
            confirmed: true,
            replace: false
        })
    ));
    Ok(())
}

#[test]
fn resume_review_shows_the_selected_location_at_minimum_width() -> Result<()> {
    let mut snapshot = saved();
    if let Some(image) = snapshot.images.first_mut() {
        image.name = "scene-in-the-forest.png · 190x200 at 16,40".into();
    }
    let user = Operator::new(snapshot);
    let text = user.screen(50, 15)?.text;
    ensure!(
        text.contains("scene-in-the-forest.png") && text.contains("16,40"),
        "{text}"
    );
    Ok(())
}

#[test]
fn small_terminal_keeps_emergency_controls_outside_text_fields() -> Result<()> {
    let (_sender, view) = watch::channel(active());
    let (commands, mut received) = mpsc::channel(2);
    let mut session = Session::new(view, commands);
    session.small = true;
    ensure!(!session.dispatch(event(Key::Char('p'))));
    ensure!(!session.dispatch(event(Key::Char('x'))));
    ensure!(matches!(received.try_recv(), Ok(Action::Pause)));
    ensure!(matches!(received.try_recv(), Ok(Action::Stop)));
    session.small = false;
    ensure!(!session.dispatch(event(Key::Char('i'))));
    session.small = true;
    ensure!(!session.dispatch(event(Key::Char('x'))));
    ensure!(received.try_recv().is_err());
    Ok(())
}

#[test]
fn stale_id_generation_or_mode_requires_fresh_review() -> Result<()> {
    for change in 0..3 {
        let mut user = Operator::new(addition());
        ensure!(user.key('s').is_none());
        match change {
            0 => user.snapshot.preview_id = 20,
            1 => user.snapshot.generation = 42,
            _ => user.snapshot.preview_modes = vec![PaintMode::Repair],
        }
        user.state.sync(&user.snapshot);
        ensure!(user.key('y').is_none());
        if change == 2 {
            ensure!(user.screen(50, 15)?.text.contains("Repair"));
        }
    }
    Ok(())
}

#[test]
fn short_log_can_reach_earliest_drop_and_its_reason() -> Result<()> {
    let mut snapshot = active();
    snapshot
        .drops
        .push("+8s accepted 40→5/s · GET 120→15/s · POST slots 48→2 · nodes 2→0".into());
    snapshot
        .drops
        .extend((1..8).map(|number| format!("+{number}s backlog")));
    let mut user = Operator::new(snapshot);
    ensure!(user.key('6').is_none() && user.key('z').is_none());
    for _ in 0..7 {
        ensure!(user.press(Key::PageUp).is_none());
    }
    let text = user.screen(50, 15)?.text;
    ensure!(
        text.contains("+8s accepted") && text.contains("nodes 2→0"),
        "{text}"
    );
    Ok(())
}

#[test]
fn dashboard_distinguishes_coverage_from_progress_and_surfaces_drops() -> Result<()> {
    let mut user = Operator::new(Snapshot {
        drops: vec!["Node offline".into(), "Price backlog".into()],
        phase: Phase::Running,
        ..active()
    });
    let text = user.screen(50, 15)?.text;
    for field in ["Awake", "On board 3/10", "Passed 7/10"] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    ensure!(user.key('6').is_none() && user.key('z').is_none());
    let logs = user.screen(50, 15)?.text;
    ensure!(
        logs.contains("Node offline") && logs.contains("Price backlog"),
        "{logs}"
    );
    Ok(())
}
