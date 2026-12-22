use std::sync::Arc;

use crossterm::event::{Event, KeyCode as Key, KeyEvent, KeyEventKind, KeyModifiers};
use model::{
    Action, ImageControl, ImageState, Order, PaintMode, Phase, Preview, Request, Snapshot,
};
use tui_input::backend::crossterm::EventHandler as _;
use tui_input::{Input, InputRequest};

use crate::files::{Browser, expand};

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Page {
    #[default]
    Dashboard,
    Help,
    Browser,
    Settings,
    Jobs,
    Remove(u64),
    RetryImage(RetryTarget),
    Applying,
    Preview,
    Confirm,
    Retry,
    Finish,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetryTarget {
    generation: u64,
    index: usize,
    mode: PaintMode,
    unresolved: usize,
    dry_run: bool,
}

pub(crate) fn retry_target(snapshot: &Snapshot, index: usize) -> Option<RetryTarget> {
    let image = snapshot.images.get(index)?;
    (snapshot.phase == Phase::Running
        && snapshot.coordinator
        && !snapshot.adding
        && (!snapshot.dry_only || snapshot.dry_run)
        && image.state == ImageState::Incomplete
        && matches!(image.mode, PaintMode::Once | PaintMode::Repair))
    .then_some(RetryTarget {
        generation: snapshot.generation,
        index,
        mode: image.mode,
        unresolved: image.unresolved,
        dry_run: snapshot.dry_run,
    })
}

#[derive(Clone, Copy)]
pub(crate) enum Field {
    Path,
    Name,
    Width,
    Height,
    Position,
}

pub(crate) const PANELS: [usize; 6] = [1, 2, 3, 4, 5, 6];
const WORKER_PANELS: [usize; 4] = [1, 2, 3, 6];

#[derive(Default)]
pub(crate) struct State {
    pub page: Page,
    pub edit: Option<Field>,
    pub input: Input,
    pub browser: Browser,
    pub request: Request,
    pub mode: PaintMode,
    pub image: usize,
    pub draft_generation: Option<u64>,
    pub preview_key: (u64, u64),
    pub candidate: usize,
    pub notice: String,
    pub focus: usize,
    pub expanded: bool,
    pub hidden: Vec<usize>,
    pub node: usize,
    pub log_offset: usize,
    pub drop_offset: usize,
    pub panel_page: isize,
    pub help_offset: usize,
    pub preview: Option<Arc<Preview>>,
    pub first_target: bool,
    pub previous: Page,
    pub confirmation: Option<Confirmation>,
    pub pending_name: Option<String>,
}

pub(crate) struct Confirmation {
    author: String,
    endpoint: String,
    key: (u64, u64),
    modes: Vec<PaintMode>,
    checkpoint: Option<Checkpoint>,
}

struct Checkpoint {
    status: String,
    job: String,
    phase: Phase,
    totals: [usize; 3],
    mode: (bool, bool),
    resumable: bool,
    synced: bool,
}

impl Checkpoint {
    fn new(snapshot: &Snapshot) -> Self {
        Self {
            status: snapshot.status.clone(),
            job: snapshot.job.clone(),
            phase: snapshot.phase,
            totals: [snapshot.total, snapshot.passed, snapshot.unresolved],
            mode: (snapshot.dry_run, snapshot.dry_only),
            resumable: snapshot.resumable,
            synced: snapshot.synced,
        }
    }

    fn matches(&self, snapshot: &Snapshot) -> bool {
        self.status == snapshot.status
            && self.job == snapshot.job
            && self.phase == snapshot.phase
            && self.totals == [snapshot.total, snapshot.passed, snapshot.unresolved]
            && self.mode == (snapshot.dry_run, snapshot.dry_only)
            && self.resumable == snapshot.resumable
            && self.synced == snapshot.synced
    }
}

impl Confirmation {
    fn new(snapshot: &Snapshot) -> Self {
        Self {
            author: painter(snapshot).into(),
            endpoint: snapshot.endpoint.clone(),
            key: (snapshot.generation, snapshot.preview_id),
            modes: snapshot.preview_modes.clone(),
            checkpoint: (!snapshot.adding).then(|| Checkpoint::new(snapshot)),
        }
    }

    fn matches(&self, snapshot: &Snapshot) -> bool {
        self.author == painter(snapshot)
            && self.endpoint == snapshot.endpoint
            && self.key == (snapshot.generation, snapshot.preview_id)
            && self.modes == snapshot.preview_modes
            && snapshot.coordinator
            // Existing jobs keep publishing during review of an addition.
            && self.checkpoint.as_ref().map_or_else(
                || snapshot.adding && snapshot.phase == Phase::Running,
                |checkpoint| !snapshot.adding && checkpoint.matches(snapshot),
            )
    }
}

pub(crate) fn recovery(snapshot: &Snapshot) -> bool {
    !snapshot.adding && snapshot.resumable && snapshot.status.starts_with("Resume:")
}

pub(crate) fn painter(snapshot: &Snapshot) -> &str {
    if snapshot.adding || snapshot.phase == Phase::Running || recovery(snapshot) {
        &snapshot.locked_author
    } else {
        &snapshot.author
    }
}

pub(crate) const fn can_edit(phase: Phase) -> bool {
    matches!(
        phase,
        Phase::Idle | Phase::Stopped | Phase::Finished | Phase::Paused
    )
}

pub(crate) const fn panels(snapshot: &Snapshot) -> &'static [usize] {
    if snapshot.coordinator {
        &PANELS
    } else {
        &WORKER_PANELS
    }
}

fn valid_name(name: &str) -> bool {
    (1..=16).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b" _.-".contains(&byte))
}

const fn next_order(order: Order) -> Order {
    match order {
        Order::Progressive => Order::Scanline,
        Order::Scanline => Order::Center,
        Order::Center => Order::Random,
        Order::Random => Order::Progressive,
    }
}

const fn toggle(state: ImageState) -> Option<ImageControl> {
    match state {
        ImageState::Paused => Some(ImageControl::Resume),
        ImageState::Finished | ImageState::Incomplete => None,
        ImageState::Queued
        | ImageState::Drawing
        | ImageState::Checking
        | ImageState::Repairing
        | ImageState::Defending => Some(ImageControl::Pause),
    }
}

fn increment(index: usize, count: usize) -> usize {
    index.saturating_add(1).min(count.saturating_sub(1))
}

type EditResult<T> = Result<T, String>;

const fn control(snapshot: &Snapshot, code: Key) -> Option<Action> {
    match (snapshot.phase, code) {
        (Phase::Running, Key::Char('p' | ' ')) => Some(Action::Pause),
        (Phase::Running | Phase::Paused, Key::Char('x')) => Some(Action::Stop),
        (Phase::Stopped | Phase::Paused, Key::Char('r' | ' ')) => Some(Action::Resume),
        (Phase::Idle, Key::Char('r' | ' ')) if snapshot.resumable => Some(Action::Resume),
        (Phase::Preparing, Key::Esc) => Some(Action::CancelPreview),
        (Phase::Running, Key::Esc) if snapshot.adding => Some(Action::CancelPreview),
        (Phase::Conflict, Key::Char('j')) => Some(Action::Join),
        _ => None,
    }
}

fn size(text: &str) -> EditResult<Option<u32>> {
    if text.is_empty() {
        return Ok(None);
    }
    text.parse::<u32>()
        .ok()
        .filter(|pixels| *pixels > 0)
        .map(Some)
        .ok_or_else(|| "Use a positive size or clear for original.".into())
}

type Coordinates = (u16, u16);
fn position(text: &str) -> EditResult<Option<Coordinates>> {
    if text.is_empty() {
        return Ok(None);
    }
    text.split_once(',')
        .and_then(|(left, top)| Some((left.trim().parse().ok()?, top.trim().parse().ok()?)))
        .map(Some)
        .ok_or_else(|| "Enter X,Y from 0,0 or clear for Auto.".into())
}

impl State {
    pub(crate) fn new(snapshot: &Snapshot) -> Self {
        let mut state = Self {
            request: Request {
                dry_run: snapshot.dry_only || snapshot.dry_run,
                ..Request::default()
            },
            focus: 1,
            first_target: true,
            ..Self::default()
        };
        state.sync(snapshot);
        state
    }

    pub(crate) fn sync(&mut self, snapshot: &Snapshot) {
        if self.pending_name.as_ref() == Some(&snapshot.author) {
            self.pending_name = None;
        }
        // Never reinterpret the tail of an edit as commands on a newly opened page.
        if self.edit.is_some() {
            return;
        }
        self.sync_dashboard(snapshot);
        self.sync_preview(snapshot);
    }

    fn sync_jobs(&mut self, snapshot: &Snapshot) {
        self.image = self.image.min(snapshot.images.len().saturating_sub(1));
        if matches!(self.page, Page::Remove(generation) if generation != snapshot.generation) {
            self.page = Page::Jobs;
        }
        if let Page::RetryImage(target) = self.page
            && retry_target(snapshot, self.image) != Some(target)
        {
            self.page = Page::Jobs;
        }
        if matches!(
            self.page,
            Page::Jobs | Page::Remove(_) | Page::RetryImage(_)
        ) && (snapshot.phase != Phase::Running || snapshot.images.is_empty() || snapshot.adding)
        {
            self.page = Page::Dashboard;
        }
    }

    fn sync_dashboard(&mut self, snapshot: &Snapshot) {
        self.sync_jobs(snapshot);
        self.node = self.node.min(snapshot.nodes.len().saturating_sub(1));
        self.log_offset = self.log_offset.min(snapshot.logs.len().saturating_sub(1));
        self.drop_offset = self.drop_offset.min(snapshot.drops.len().saturating_sub(1));
        if !panels(snapshot).contains(&self.focus) {
            self.focus = 1;
            self.hidden.clear();
        }
        if !snapshot.coordinator || snapshot.phase == Phase::Conflict {
            if self.page != Page::Help {
                self.page = Page::Dashboard;
            }
            self.edit = None;
        }
        if matches!(self.page, Page::Retry | Page::Finish) && !self.confirmed_target(snapshot) {
            self.page = Page::Dashboard;
        }
    }

    fn sync_preview(&mut self, snapshot: &Snapshot) {
        if snapshot.coordinator
            && (snapshot.phase == Phase::Ready
                || (snapshot.phase == Phase::Running && snapshot.adding))
            && let Some(preview) = &snapshot.preview
        {
            self.show_preview(snapshot, preview);
            return;
        }
        if self.preview.take().is_some() {
            self.first_target = false;
        }
        if self.page == Page::Applying
            && !matches!(snapshot.phase, Phase::Paused | Phase::Preparing)
        {
            self.page = Page::Dashboard;
        }
        if matches!(self.page, Page::Preview | Page::Confirm) {
            self.page = Page::Dashboard;
            self.edit = None;
        }
    }

    pub(crate) fn confirmed_target(&self, snapshot: &Snapshot) -> bool {
        self.confirmation
            .as_ref()
            .is_some_and(|prior| prior.matches(snapshot))
    }

    /// Only a new engine-owned preview may open the start workflow.
    fn show_preview(&mut self, snapshot: &Snapshot, preview: &Arc<Preview>) {
        if self
            .preview
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, preview))
            && self.preview_key == (snapshot.generation, snapshot.preview_id)
            && snapshot.preview_modes.first() == Some(&self.mode)
        {
            if self.page == Page::Confirm && !self.can_confirm(snapshot, preview) {
                self.page = Page::Preview;
                self.notice = "Target changed. Review before starting.".into();
            }
            return;
        }
        self.open_preview(snapshot, preview);
    }

    fn open_preview(&mut self, snapshot: &Snapshot, preview: &Arc<Preview>) {
        self.first_target &= self.preview.is_none() && !recovery(snapshot) && !snapshot.adding;
        self.preview_key = (snapshot.generation, snapshot.preview_id);
        self.image = 0;
        self.mode = snapshot.preview_modes.first().copied().unwrap_or_default();
        self.draft_generation = snapshot.adding.then_some(snapshot.generation);
        self.preview = Some(Arc::clone(preview));
        self.request = preview.request.clone();
        self.candidate = 0;
        self.notice.clear();
        self.edit = None;
        self.page = Page::Preview;
    }

    fn can_confirm(&self, snapshot: &Snapshot, preview: &Arc<Preview>) -> bool {
        self.confirmed_target(snapshot) && self.valid_preview(snapshot, preview)
    }

    pub(crate) fn reject(&mut self, command: &Action) {
        if matches!(command, Action::CancelPreview | Action::Append { .. })
            && self.preview.is_some()
        {
            self.page = Page::Preview;
        }
        if matches!(command, Action::SetName(_)) {
            self.pending_name = None;
            self.edit = Some(Field::Name);
        }
        if matches!(command, Action::Plan { .. }) {
            self.page = Page::Settings;
        }
        self.notice = "Engine busy. Try again.".into();
    }

    pub(crate) fn suspend_confirmation(&mut self) {
        if matches!(self.page, Page::Remove(_) | Page::RetryImage(_)) {
            self.page = Page::Jobs;
        }
        if self.page == Page::Confirm {
            self.page = Page::Preview;
        }
        if matches!(self.page, Page::Retry | Page::Finish) {
            self.page = Page::Dashboard;
        }
    }

    fn insertable(&self, letter: char) -> bool {
        !letter.is_control() && self.input.value().len().saturating_add(letter.len_utf8()) <= 4096
    }

    fn paste(&mut self, text: &str) {
        if self.edit.is_none() {
            return;
        }
        for letter in text.chars() {
            if self.insertable(letter) {
                let _ = self.input.handle(InputRequest::InsertChar(letter));
            }
        }
    }

    pub(crate) fn event(&mut self, snapshot: &Snapshot, event: Event) -> Option<Action> {
        if let Event::Paste(text) = event {
            self.paste(&text);
            return None;
        }
        let Event::Key(key) = event else { return None };
        if key.kind == KeyEventKind::Release {
            return None;
        }
        self.route(snapshot, key)
    }

    fn route(&mut self, snapshot: &Snapshot, key: KeyEvent) -> Option<Action> {
        if key.modifiers == KeyModifiers::CONTROL && key.code == Key::Char('c') {
            return Some(Action::Quit);
        }
        self.notice.clear();
        if let Some(field) = self.edit {
            return self.edit_key(snapshot, field, key);
        }
        let modifiers = KeyModifiers::CONTROL | KeyModifiers::ALT;
        if key.modifiers.intersects(modifiers)
            || (key.kind == KeyEventKind::Repeat && matches!(key.code, Key::Char('s' | 'y')))
        {
            return None;
        }
        self.dispatch(snapshot, key.code)
    }

    fn edit_key(&mut self, snapshot: &Snapshot, field: Field, key: KeyEvent) -> Option<Action> {
        let disabled = !snapshot.coordinator || snapshot.phase == Phase::Conflict;
        if disabled && key.code == Key::Enter {
            self.notice = "Editing unavailable. Esc to cancel.".into();
            return None;
        }
        let command = self.editor(field, key);
        if let Some(Action::SetName(name)) = &command
            && name != &snapshot.author
        {
            self.pending_name = Some(name.clone());
            self.first_target = false;
        }
        if self.edit.is_none() {
            self.sync(snapshot);
        }
        command
    }

    fn editor(&mut self, field: Field, key: KeyEvent) -> Option<Action> {
        match (key.code, key.modifiers) {
            (Key::Esc, _) => self.edit = None,
            (Key::Enter, _) => match self.apply(field) {
                Ok(command) => {
                    self.edit = None;
                    return command;
                }
                Err(error) => self.notice = error,
            },
            (Key::Char('u'), mods) if mods.contains(KeyModifiers::CONTROL) => self.input.reset(),
            (Key::Char(letter), _) if !self.insertable(letter) => {}
            _ => {
                let _ = self.input.handle_event(&Event::Key(key));
            }
        }
        None
    }

    const fn local_key(&self, code: Key) -> bool {
        matches!(
            (self.page, code),
            (Page::Settings, Key::Char('p')) | (Page::Jobs, Key::Char(' '))
        )
    }

    fn dispatch(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        if snapshot.coordinator
            && !self.local_key(code)
            && let Some(action @ (Action::Pause | Action::Stop)) = control(snapshot, code)
        {
            self.suspend_confirmation();
            return Some(action);
        }
        match self.page {
            Page::Dashboard => return self.dashboard(snapshot, code),
            Page::Settings => return self.settings(snapshot, code),
            Page::Jobs | Page::Remove(_) | Page::RetryImage(_) => return self.jobs(snapshot, code),
            Page::Applying => return self.applying(snapshot, code),
            Page::Preview => return self.preview_key(snapshot, code),
            Page::Confirm => return self.confirm(snapshot, code),
            Page::Retry | Page::Finish => return self.checkpoint_action(snapshot, code),
            Page::Help => self.help(code),
            Page::Browser => self.choose(code),
        }
        None
    }

    // An accepted addition drains receipts and saves under Preparing. It is not
    // a new placement that a delayed Esc can cancel.
    fn applying(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        if code == Key::Char('x') && snapshot.phase == Phase::Preparing {
            return Some(Action::Stop);
        }
        if code == Key::Char('q') {
            return Some(Action::Quit);
        }
        if snapshot.phase == Phase::Paused && code == Key::Char('r') {
            self.page = Page::Dashboard;
            return Some(Action::Resume);
        }
        None
    }

    fn jobs(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        let generation = snapshot.generation;
        let image = snapshot.images.get(self.image)?;
        let control = if self.page != Page::Jobs {
            self.confirm_image(snapshot, code)?
        } else if code == Key::Char(' ') {
            toggle(image.state)?
        } else {
            self.select_job(snapshot, code);
            return None;
        };
        Some(Action::Image {
            index: self.image,
            control,
            generation,
        })
    }

    fn confirm_image(&mut self, snapshot: &Snapshot, code: Key) -> Option<ImageControl> {
        let prompt = self.page;
        self.page = Page::Jobs;
        match (prompt, code) {
            (Page::Remove(target), Key::Char('y')) if target == snapshot.generation => {
                Some(ImageControl::Stop)
            }
            (Page::RetryImage(target), Key::Char('y'))
                if retry_target(snapshot, self.image) == Some(target) =>
            {
                Some(ImageControl::Retry)
            }
            _ => None,
        }
    }

    fn select_job(&mut self, snapshot: &Snapshot, code: Key) {
        let count = snapshot.images.len();
        match (code, self.image) {
            (Key::Esc | Key::Char('j'), _) => self.page = Page::Dashboard,
            (Key::Delete, _) => self.page = Page::Remove(snapshot.generation),
            (Key::Char('t'), index) => {
                if let Some(target) = retry_target(snapshot, index) {
                    self.page = Page::RetryImage(target);
                }
            }
            (Key::Up, index) => self.image = index.saturating_sub(1),
            (Key::Down, index) => self.image = increment(index, count),
            (Key::Home, _) => self.image = 0,
            (Key::End, _) => self.image = count.saturating_sub(1),
            _ => {}
        }
    }

    fn checkpoint_action(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        let retry = self.page == Page::Retry;
        self.page = Page::Dashboard;
        if code != Key::Char('y') || !self.confirmed_target(snapshot) {
            return None;
        }
        if retry {
            Some(Action::Retry)
        } else {
            Some(Action::Finish)
        }
    }

    fn retry(&mut self, snapshot: &Snapshot) -> Option<Action> {
        if snapshot.phase != Phase::Finished || snapshot.unresolved == 0 {
            return None;
        }
        if snapshot.dry_only && !snapshot.dry_run {
            return None;
        }
        self.confirmation = Some(Confirmation::new(snapshot));
        if snapshot.dry_run {
            return Some(Action::Retry);
        }
        self.page = Page::Retry;
        None
    }

    fn help(&mut self, code: Key) {
        if code == Key::Down {
            self.help_offset = increment(self.help_offset, HELP.len());
        } else if code == Key::Up {
            self.help_offset = self.help_offset.saturating_sub(1);
        } else {
            self.page = Page::Dashboard;
        }
    }

    fn dashboard(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        if code == Key::Char('q') {
            return Some(Action::Quit);
        }
        if code == Key::Char('c') && can_edit(snapshot.phase) {
            return Some(Action::Calibrate);
        }
        if snapshot.coordinator {
            if code == Key::Char('t') {
                return self.retry(snapshot);
            }
            if let Some(command) = control(snapshot, code) {
                return Some(command);
            }
            if snapshot.phase != Phase::Conflict {
                self.job_key(snapshot, code);
            }
        }
        self.navigate(snapshot, code);
        None
    }

    fn draft(&mut self, snapshot: &Snapshot, code: Key) {
        let running = snapshot.phase == Phase::Running;
        self.draft_generation = running.then_some(snapshot.generation);
        self.mode = PaintMode::default();
        if running {
            self.request = Request {
                dry_run: snapshot.dry_run,
                ..Request::default()
            };
        }
        if code == Key::Char('o') {
            self.browse();
        } else if code == Key::Char('i') {
            self.edit_field(Field::Path, snapshot);
        } else {
            self.page = Page::Settings;
        }
    }

    fn job_key(&mut self, snapshot: &Snapshot, code: Key) {
        let running = snapshot.phase == Phase::Running;
        let editable = !snapshot.adding && (running || can_edit(snapshot.phase));
        match (code, editable) {
            (Key::Char('j'), true) if running && !snapshot.images.is_empty() => {
                self.page = Page::Jobs;
            }
            (Key::Char('o' | 'i' | 'e'), true) => self.draft(snapshot, code),
            (Key::Char('n'), _) if !snapshot.adding => self.edit_field(Field::Name, snapshot),
            (Key::Char('d'), true) if !running => self.mode(snapshot),
            (Key::Char('f'), true)
                if !running && (snapshot.resumable || snapshot.unresolved > 0) =>
            {
                self.confirmation = Some(Confirmation::new(snapshot));
                self.page = Page::Finish;
            }
            _ => {}
        }
    }

    fn navigate(&mut self, snapshot: &Snapshot, code: Key) {
        let previous = self.focus;
        match (code, self.focus) {
            (Key::Char('?') | Key::F(1), _) => {
                self.help_offset = 0;
                self.page = Page::Help;
            }
            (Key::Up, 3) => self.node = self.node.saturating_sub(1),
            (Key::Down, 3) => self.node = increment(self.node, snapshot.nodes.len()),
            (Key::Up | Key::Down | Key::PageUp | Key::PageDown, 6) => {
                self.scroll_log(snapshot, code);
            }
            (Key::Char('z') | Key::Enter, _) => self.expanded = !self.expanded,
            (Key::Esc, _) => self.expanded = false,
            (Key::Char('a'), _) => {
                self.hidden.clear();
                self.expanded = false;
            }
            _ => self.focus_key(snapshot, code),
        }
        self.update_panel_page(previous, code);
    }

    fn scroll_log(&mut self, snapshot: &Snapshot, code: Key) {
        match (code, self.expanded) {
            (Key::Up, _) => self.log_offset = increment(self.log_offset, snapshot.logs.len()),
            (Key::Down, _) => self.log_offset = self.log_offset.saturating_sub(1),
            (Key::PageUp, true) => {
                self.drop_offset = increment(self.drop_offset, snapshot.drops.len());
            }
            (Key::PageDown, true) => self.drop_offset = self.drop_offset.saturating_sub(1),
            _ => {}
        }
    }

    const fn update_panel_page(&mut self, previous: usize, code: Key) {
        self.panel_page = if !self.expanded || self.focus != previous {
            0
        } else {
            match (self.focus, code) {
                (2 | 4, Key::Up | Key::PageUp) => self.panel_page.saturating_sub(1),
                (2 | 4, Key::Down | Key::PageDown) => self.panel_page.saturating_add(1),
                _ => self.panel_page,
            }
        };
    }

    // The current terminal size and number of price buckets are known only at draw time.
    pub(crate) fn page_index(&self, pages: usize) -> usize {
        let count = isize::try_from(pages).unwrap_or(isize::MAX).max(1);
        self.panel_page.rem_euclid(count).unsigned_abs()
    }

    fn focus_key(&mut self, snapshot: &Snapshot, code: Key) {
        let available = panels(snapshot);
        if let Key::Char(digit @ '1'..='6') = code {
            let target = usize::from(u8::try_from(digit).unwrap_or_default().saturating_sub(b'0'));
            if available.contains(&target) {
                self.focus = target;
                self.hidden.retain(|panel| *panel != target);
            }
            return;
        }
        if code == Key::Char('h') && self.hidden.len().saturating_add(1) < available.len() {
            self.hidden.push(self.focus);
        }
        if code == Key::BackTab {
            self.cycle(available.iter().rev());
        }
        if matches!(code, Key::Tab | Key::Char('h')) {
            self.cycle(available.iter());
        }
    }

    fn cycle<'panels>(&mut self, order: impl Iterator<Item = &'panels usize> + Clone) {
        let mut repeated = order.copied().cycle();
        let _ = repeated
            .by_ref()
            .take(PANELS.len())
            .find(|panel| *panel == self.focus);
        self.focus = repeated
            .take(PANELS.len())
            .find(|panel| !self.hidden.contains(panel))
            .unwrap_or(self.focus);
    }

    fn browse(&mut self) {
        self.previous = self.page;
        self.page = Page::Browser;
        if let Err(error) = self.browser.open(&self.request.path) {
            self.notice = error.to_string();
        }
    }

    fn choose(&mut self, code: Key) {
        if code == Key::Esc {
            self.page = self.previous;
            return;
        }
        if matches!(code, Key::Char('i' | '/')) {
            self.edit = Some(Field::Path);
            self.input.reset();
            return;
        }
        match self.browser.key(code) {
            Ok(Some(path)) => {
                self.request.path = path;
                self.page = Page::Settings;
            }
            Ok(None) => {}
            Err(error) => self.notice = error.to_string(),
        }
    }

    fn mode(&mut self, snapshot: &Snapshot) {
        self.request.dry_run = snapshot.dry_only || !self.request.dry_run;
        if snapshot.dry_only {
            self.notice = "Dry Run locked by --dry-run".into();
        }
    }

    fn settings(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        if code == Key::Enter {
            return self.prepare(snapshot);
        }
        if code == Key::Esc {
            self.page = Page::Dashboard;
        }
        if let Key::Char(letter) = code {
            self.setting(snapshot, letter);
        }
        None
    }

    fn setting(&mut self, snapshot: &Snapshot, letter: char) {
        match letter {
            'o' => self.browse(),
            'i' => self.edit_field(Field::Path, snapshot),
            'n' if self.draft_generation.is_none() => self.edit_field(Field::Name, snapshot),
            'w' => self.edit_field(Field::Width, snapshot),
            'h' => self.edit_field(Field::Height, snapshot),
            'p' => self.edit_field(Field::Position, snapshot),
            'a' => self.request.position = None,
            'r' => self.request.order = next_order(self.request.order),
            'd' if self.draft_generation.is_none() => self.mode(snapshot),
            'm' => {
                self.mode = match self.mode {
                    PaintMode::Defend => PaintMode::Once,
                    PaintMode::Once => PaintMode::Repair,
                    PaintMode::Repair => PaintMode::Defend,
                };
            }
            _ => {}
        }
    }

    fn prepare(&mut self, snapshot: &Snapshot) -> Option<Action> {
        if self.request.path.as_os_str().is_empty() {
            self.browse();
            return None;
        }
        let available = self.draft_generation.map_or_else(
            || can_edit(snapshot.phase),
            |generation| generation == snapshot.generation && snapshot.phase == Phase::Running,
        );
        if !available || snapshot.adding {
            self.notice = "Job changed or busy. Esc to return.".into();
            return None;
        }
        self.request.dry_run |= snapshot.dry_only;
        self.page = Page::Dashboard;
        Some(Action::Plan {
            request: self.request.clone(),
            mode: self.mode,
        })
    }

    fn edit_field(&mut self, field: Field, snapshot: &Snapshot) {
        self.edit = Some(field);
        let draft = &self.request;
        let dimension =
            |pixels: Option<u32>| pixels.map(|count| count.to_string()).unwrap_or_default();
        self.input = Input::new(match field {
            Field::Path => draft.path.to_string_lossy().into_owned(),
            Field::Name => snapshot.author.clone(),
            Field::Width => dimension(draft.width),
            Field::Height => dimension(draft.height),
            Field::Position => draft
                .position
                .map(|(left, top)| format!("{left},{top}"))
                .unwrap_or_default(),
        });
    }

    fn path(&mut self) -> Result<(), String> {
        let raw = self.input.value();
        if raw.trim().is_empty() {
            return Err("Enter a path to a PNG or JPEG file.".into());
        }
        let path = expand(raw);
        if path.is_dir() {
            self.browser
                .open(&path)
                .map_err(|error| error.to_string())?;
            if self.page != Page::Browser {
                self.previous = self.page;
            }
            self.page = Page::Browser;
        } else {
            self.request.path = path;
            self.page = Page::Settings;
        }
        Ok(())
    }

    fn apply(&mut self, field: Field) -> EditResult<Option<Action>> {
        let text = self.input.value().trim();
        match field {
            Field::Path => self.path()?,
            Field::Name if valid_name(text) => return Ok(Some(Action::SetName(text.into()))),
            Field::Name => return Err("Use 1-16 letters A-Z, digits, spaces or _ . -".into()),
            Field::Width => (self.request.width, self.request.height) = (size(text)?, None),
            Field::Height => (self.request.width, self.request.height) = (None, size(text)?),
            Field::Position => self.request.position = position(text)?,
        }
        Ok(None)
    }

    fn preview_key(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        let count = self.preview.as_ref()?.candidates.len();
        let previous = self.candidate;
        match (code, recovery(snapshot)) {
            (Key::Left | Key::Up, true) => self.image = self.image.saturating_sub(1),
            (Key::Right | Key::Down | Key::Tab, true) => {
                self.image = increment(self.image, snapshot.images.len());
            }
            (Key::Left | Key::Up, _) => self.candidate = previous.saturating_sub(1),
            (Key::Right | Key::Down | Key::Tab, _) => self.candidate = increment(previous, count),
            (Key::Char('n'), false) if !snapshot.adding => self.edit_field(Field::Name, snapshot),
            (Key::Char('e') | Key::Esc, _) => return Some(self.cancel(code)),
            (Key::Char('s'), _) => return self.start(snapshot),
            _ => {}
        }
        if self.candidate != previous {
            self.first_target = false;
        }
        None
    }

    fn cancel(&mut self, code: Key) -> Action {
        self.page = if code == Key::Esc {
            Page::Dashboard
        } else {
            Page::Settings
        };
        self.first_target = false;
        Action::CancelPreview
    }

    fn confirm(&mut self, snapshot: &Snapshot, code: Key) -> Option<Action> {
        if code == Key::Char('y') && self.confirmed_target(snapshot) {
            return self.start(snapshot);
        }
        self.page = Page::Preview;
        None
    }

    fn valid_preview(&self, snapshot: &Snapshot, preview: &Arc<Preview>) -> bool {
        let phase_valid = if snapshot.adding {
            snapshot.phase == Phase::Running && snapshot.dry_run == preview.request.dry_run
        } else {
            snapshot.phase == Phase::Ready
        };
        phase_valid
            && self.preview_key == (snapshot.generation, snapshot.preview_id)
            && (snapshot.synced || preview.request.dry_run)
            && snapshot.coordinator
            && self.candidate < preview.candidates.len()
            && snapshot
                .preview
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, preview))
            && (!snapshot.dry_only || preview.request.dry_run)
    }

    fn review(&self, snapshot: &Snapshot, preview: &Arc<Preview>) -> Result<(), &'static str> {
        if !self.valid_preview(snapshot, preview) {
            return Err("No valid placement. Prepare again.");
        }
        if recovery(snapshot) && self.image.saturating_add(1) < snapshot.images.len() {
            return Err("↓ Review each image before resuming.");
        }
        if !preview.request.dry_run
            && !snapshot.adding
            && !recovery(snapshot)
            && (self.pending_name.is_some() || !valid_name(&snapshot.author))
        {
            return Err("Set a valid nickname with n before starting Live.");
        }
        Ok(())
    }

    fn start(&mut self, snapshot: &Snapshot) -> Option<Action> {
        let preview = self.preview.as_ref()?;
        if let Err(reason) = self.review(snapshot, preview) {
            self.notice = reason.into();
            return None;
        }
        let dry = preview.request.dry_run;
        let skip = snapshot.yes && self.first_target;
        if self.page != Page::Confirm && (snapshot.adding || snapshot.resumable || (!dry && !skip))
        {
            self.page = Page::Confirm;
            self.confirmation = Some(Confirmation::new(snapshot));
            return None;
        }
        Some(self.submit(snapshot))
    }

    fn submit(&mut self, snapshot: &Snapshot) -> Action {
        // --yes is the engine's one-shot permission, not a manual confirmation.
        let confirmed = self.page == Page::Confirm;
        // On rejection Ready persists: leave an escape route to settings.
        self.page = Page::Preview;
        self.first_target = false;
        if snapshot.adding {
            self.page = Page::Applying;
            return Action::Append {
                candidate: self.candidate,
                preview_id: snapshot.preview_id,
            };
        }
        Action::Start {
            candidate: self.candidate,
            confirmed,
            replace: snapshot.resumable && !recovery(snapshot),
        }
    }
}

pub(crate) const HELP: &[&str] = &[
    "o   Browse PNG / JPEG    i   Type a path",
    "e   Edit job settings    n   Nickname",
    "d   Dry Run / Live       c   Calibrate",
    "p   Pause all            r   Resume all",
    "x   Stop all and save    f   Finish / discard",
    "Running: o/i/e add one image to the queue",
    "j Jobs: ↑↓ select   Space pause / resume",
    "Delete then y stops just the selected job",
    "t then y retries an incomplete Once / Repair",
    "t   Retry unresolved     j   Join as worker",
    "1-6 Focus panel          Tab Next panel",
    "z   Expand / restore     h   Hide panel",
    "a   Show all             ↑↓  Nodes / log",
    "2 z ↑↓ Price mix · expected at quoted prices",
    "Net: coverage/s · Eff: net / expected",
    "3   ↑↓ select peer · z expand RTT · × gap",
    "4 z ↑↓ Network · HTTP versions & failures",
    "6 z Recent drops · PgUp/PgDn browse",
    "?   Help                 q   Quit",
    "Settings: w/h scale, p position, a Auto",
    "m Mode: Defend keeps colors on the board",
    "Once: one pass. Repair: recheck and fix.",
    "One image draws at a time; others defend.",
    "Space pauses all while choosing an image.",
    "Resume: ↑↓ review every saved image first.",
    "r changes order. Enter finds placements.",
    "Placements: ↑↓ select, s start, y confirm",
    "Esc cancels. Ctrl+C quits from any view.",
];
