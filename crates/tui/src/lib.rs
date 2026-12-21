//! Keyboard-driven coordinator and worker displays.

mod files;
mod input;
mod render;

use anyhow::{Context as _, Result};
use core::time::Duration;
use crossterm::{
    cursor::Show,
    event::{
        self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEventKind,
        KeyModifiers,
    },
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use input::{Page, State, painter, retry_target};
use model::{Action, ImageControl, Phase, Snapshot};
use ratatui::{Terminal, backend::CrosstermBackend};
use std::io::stdout;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

struct Restore;

impl Drop for Restore {
    fn drop(&mut self) {
        let _ = execute!(stdout(), DisableBracketedPaste, Show, LeaveAlternateScreen);
        let _ = disable_raw_mode();
    }
}

/// Owns the local terminal on a dedicated synchronous thread until quit or engine shutdown.
///
/// # Errors
/// Returns an error on terminal setup, drawing or input failure.
pub fn run(snapshots: watch::Receiver<Snapshot>, actions: mpsc::Sender<Action>) -> Result<()> {
    enable_raw_mode().context("Cannot enable terminal raw mode")?;
    let _restore = Restore;
    execute!(stdout(), EnterAlternateScreen, EnableBracketedPaste)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
    let mut session = Session::new(snapshots, actions);
    while !session.actions.is_closed() && session.refresh() {
        if session.dirty {
            let _ = terminal.draw(|frame| session.draw(frame))?;
        }
        if event::poll(Duration::from_millis(60))? && session.dispatch(event::read()?) {
            break;
        }
    }
    Ok(())
}

struct Session {
    snapshots: watch::Receiver<Snapshot>,
    actions: mpsc::Sender<Action>,
    snapshot: Snapshot,
    state: State,
    small: bool,
    dirty: bool,
}

impl Session {
    fn new(mut snapshots: watch::Receiver<Snapshot>, actions: mpsc::Sender<Action>) -> Self {
        let snapshot = snapshots.borrow_and_update().clone();
        let state = State::new(&snapshot);
        Self {
            snapshots,
            actions,
            snapshot,
            state,
            small: false,
            dirty: true,
        }
    }

    // Never hold the watch read lock across terminal I/O or filesystem navigation.
    fn refresh(&mut self) -> bool {
        let Ok(changed) = self.snapshots.has_changed() else {
            return false;
        };
        if changed {
            self.snapshot = self.snapshots.borrow_and_update().clone();
            self.state.sync(&self.snapshot);
            self.dirty = true;
        }
        true
    }

    fn draw(&mut self, frame: &mut ratatui::Frame) {
        self.small = render::too_small(frame.area());
        if self.small {
            self.state.suspend_confirmation();
        }
        render::draw(frame, &self.snapshot, &self.state);
        self.dirty = false;
    }

    fn dispatch(&mut self, input: Event) -> bool {
        self.dirty = true;
        let action = if self.small {
            when_small(&input, &self.state, &self.snapshot)
        } else {
            self.state.event(&self.snapshot, input)
        };
        let Some(command) = action else { return false };
        self.send(command)
    }

    fn current(&self, command: &Action, latest: &Snapshot) -> bool {
        if matches!(command, Action::Start { .. } | Action::Append { .. }) {
            return same_target(&self.snapshot, latest);
        }
        if matches!(command, Action::Retry | Action::Finish) {
            return self.state.confirmed_target(latest);
        }
        if matches!(command, Action::Image { .. }) {
            return self.current_image(command, latest);
        }
        !matches!(command, Action::Plan { .. })
            || (self.snapshot.phase == latest.phase
                && self.snapshot.generation == latest.generation
                && latest.coordinator
                && !latest.adding)
    }

    fn current_image(&self, command: &Action, latest: &Snapshot) -> bool {
        let Action::Image {
            generation,
            control,
            index,
        } = *command
        else {
            return false;
        };
        if generation != latest.generation {
            return false;
        }
        if control == ImageControl::Retry {
            return retry_target(latest, index)
                .is_some_and(|target| retry_target(&self.snapshot, index) == Some(target));
        }
        latest.coordinator && latest.phase == Phase::Running && !latest.adding
    }

    fn send(&mut self, command: Action) -> bool {
        // poll() can span an engine update. Bind approval to the frame the user
        // saw, and hold the watch read lock only through the nonblocking enqueue.
        let latest = self.snapshots.borrow();
        if !self.current(&command, &latest) {
            if self.state.page == Page::Applying {
                self.state.page = Page::Preview;
            }
            self.state.notice = "Job changed. Review before continuing.".into();
            return false;
        }
        let quit = matches!(command, Action::Quit);
        let sent = self.actions.try_send(command);
        drop(latest);
        match sent {
            Ok(()) => quit,
            Err(mpsc::error::TrySendError::Closed(_)) => true,
            Err(mpsc::error::TrySendError::Full(rejected)) => {
                self.state.reject(&rejected);
                false
            }
        }
    }
}

fn same_target(shown: &Snapshot, latest: &Snapshot) -> bool {
    let (Some(previous), Some(current)) = (&shown.preview, &latest.preview) else {
        return false;
    };
    Arc::ptr_eq(previous, current)
        && shown.phase == latest.phase
        && shown.coordinator == latest.coordinator
        && shown.preview_id == latest.preview_id
        && shown.generation == latest.generation
        && shown.preview_modes == latest.preview_modes
        && shown.adding == latest.adding
        && painter(shown) == painter(latest)
        && shown.endpoint == latest.endpoint
        && shown.dry_run == latest.dry_run
        && (shown.adding || (shown.status == latest.status && shown.resumable == latest.resumable))
        && shown.synced == latest.synced
        && shown.dry_only == latest.dry_only
        && shown.yes == latest.yes
}

fn when_small(input: &Event, state: &State, snapshot: &Snapshot) -> Option<Action> {
    let Event::Key(key) = input else { return None };
    if key.kind != KeyEventKind::Press {
        return None;
    }
    let interrupt = key.code == KeyCode::Char('c') && key.modifiers == KeyModifiers::CONTROL;
    if interrupt {
        return Some(Action::Quit);
    }
    if !key.modifiers.is_empty() || state.edit.is_some() {
        return None;
    }
    match (key.code, snapshot.coordinator, snapshot.phase) {
        (KeyCode::Char('q'), _, _) => Some(Action::Quit),
        (KeyCode::Char('p'), true, Phase::Running) => Some(Action::Pause),
        (KeyCode::Char('x'), true, Phase::Running | Phase::Paused) => Some(Action::Stop),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
