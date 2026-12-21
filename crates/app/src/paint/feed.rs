//! Merge periodic reads into the live feed. Mandatory snapshots drain writes and replay WS edits.
use super::gate::Gate;
use canvas::Update;
use core::time::Duration;
use engine::Job;
use model::{Board, Pixel};
use std::{collections::VecDeque, mem, time::Instant};
use tokio::sync::mpsc::{Receiver, error::TryRecvError};

#[cfg(test)]
mod tests;

const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_INTERRUPTED_READS: u8 = 3;
const UPDATE_BUDGET: usize = 1024;
// Replay faster than intake so even a full WS batch per poll cannot starve catch-up.
const REPLAY_BUDGET: usize = 2 * UPDATE_BUDGET;
const REPLAY_LIMIT: usize = 2 * REPLAY_BUDGET;
const TARGET_BUDGET: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action {
    Wait,
    Refresh,
    Background,
    Ready,
    Forbidden,
    Limited(Duration),
    Disconnected,
}

#[derive(Clone, Copy)]
enum Trigger {
    Connect,
    Reload,
    Conflict,
    Audit,
}

enum Stage {
    // A superseded HTTP request still owns the only snapshot slot.
    Discard,
    Drain,
    Reading,
    Applying(Merge),
    Replay,
}

enum State {
    Connecting(Instant),
    Sync(Trigger, Stage),
    Live(Instant),
    Background(Touched, Option<Merge>),
    Terminal,
}

struct Merge {
    board: Board,
    cursor: usize,
}

// One bit per validated canvas coordinate, allocated only on the first concurrent edit.
// Repeated edits, including no-ops, cost no additional space and need no replay.
#[derive(Default)]
struct Touched(Vec<u8>);

impl Touched {
    fn record(&mut self, job: &Job, pixel: Pixel) {
        let (width, height) = job.saved().board_size;
        if u32::from(pixel.x) >= width || u32::from(pixel.y) >= height {
            return;
        }
        if self.0.is_empty()
            && let Ok(bytes) = usize::try_from(width.saturating_mul(height).div_ceil(8))
        {
            self.0.resize(bytes, 0);
        }
        let offset = u32::from(pixel.y)
            .saturating_mul(width)
            .saturating_add(u32::from(pixel.x));
        if let Ok(index) = usize::try_from(offset)
            && let Some(byte) = self.0.get_mut(index >> 3)
        {
            *byte |= 1 << (index & 7);
        }
    }

    fn contains(&self, offset: usize) -> bool {
        self.0
            .get(offset >> 3)
            .is_some_and(|byte| byte & (1 << (offset & 7)) != 0)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Review {
    #[default]
    Idle,
    Requested,
    Reading,
    Complete,
}

pub(super) struct Feed {
    gate: Gate,
    stream: Receiver<Update>,
    state: State,
    buffered: VecDeque<Pixel>,
    refreshed: bool,
    review: Review,
    consecutive_reads: u8,
    unobserved: Vec<Pixel>,
}

const fn audit_detail(step: &Stage) -> &'static str {
    match step {
        Stage::Discard => "check: discard",
        Stage::Drain => "check: drain",
        Stage::Reading => "check: read",
        Stage::Applying(_) => "check: apply",
        Stage::Replay => "check: replay",
    }
}

impl Trigger {
    const fn detail(self, stage: &Stage) -> &'static str {
        match (self, stage) {
            (Self::Audit, step) => audit_detail(step),
            (Self::Connect, Stage::Drain) => "connect: drain",
            (Self::Connect, Stage::Reading) => "connect: read",
            (Self::Connect, Stage::Applying(_)) => "connect: apply",
            (Self::Connect, Stage::Replay) => "connect: replay",
            (Self::Connect | Self::Reload, Stage::Discard) => "reload: discard",
            (Self::Reload, Stage::Drain) => "reload: drain",
            (Self::Reload, Stage::Reading) => "reload: read",
            (Self::Reload, Stage::Applying(_)) => "reload: apply",
            (Self::Reload, Stage::Replay) => "reload: replay",
            (Self::Conflict, Stage::Discard) => "409: discard",
            (Self::Conflict, Stage::Drain) => "409: drain",
            (Self::Conflict, Stage::Reading) => "409: read",
            (Self::Conflict, Stage::Applying(_)) => "409: apply",
            (Self::Conflict, Stage::Replay) => "409: replay",
        }
    }
}

impl Feed {
    pub(super) fn new(stream: Receiver<Update>) -> Self {
        let gate = Gate::default();
        gate.suspend();
        Self {
            gate,
            stream,
            state: State::Connecting(Instant::now()),
            buffered: VecDeque::new(),
            refreshed: false,
            review: Review::Idle,
            consecutive_reads: 0,
            unobserved: Vec::new(),
        }
    }

    pub(super) const fn gate(&self) -> &Gate {
        &self.gate
    }

    pub(super) const fn background_active(&self) -> bool {
        matches!(self.state, State::Background(..))
    }

    // A notification not inspected yet could be a reload, even behind a burst of pixels.
    pub(super) fn can_compute(&self) -> bool {
        (self.background_active() || matches!(self.state, State::Sync(Trigger::Conflict, _)))
            && self.stream.is_empty()
            && !self.stream.is_closed()
    }

    #[cfg(test)]
    pub(super) fn schedule_timer(&mut self) {
        if let State::Live(started) = &mut self.state {
            *started = started.checked_sub(REFRESH_INTERVAL).expect("timer");
        }
    }

    // A repair round needs a read started *after* the request. A timer
    // already in flight may complete, but must not satisfy this check.
    pub(super) const fn review(&mut self) {
        self.review = Review::Requested;
    }

    pub(super) fn take_review(&mut self) -> bool {
        if self.review != Review::Complete {
            return false;
        }
        self.review = Review::Idle;
        true
    }

    pub(super) fn audit(&mut self) {
        if matches!(self.state, State::Live(_)) || self.background_active() {
            self.begin(Trigger::Audit);
        }
    }

    pub(super) fn request_refresh(&mut self) {
        if matches!(self.state, State::Live(_)) || self.background_active() {
            self.begin(Trigger::Conflict);
        }
    }

    // This edge belongs to the last poll. Later WS arrivals belong to the next one.
    pub(super) fn take_refreshed(&mut self) -> bool {
        mem::take(&mut self.refreshed)
    }

    pub(super) fn confirm_ready(&mut self) -> Action {
        if self.stream.is_closed() {
            self.gate.suspend();
            self.state = State::Terminal;
            self.refreshed = false;
            return Action::Disconnected;
        }
        Action::Ready
    }

    pub(super) fn sync_detail(&self) -> &'static str {
        match &self.state {
            State::Connecting(_) => "connect: ws",
            State::Sync(trigger, stage) => trigger.detail(stage),
            State::Background(_, None) => "timer: read",
            State::Background(_, Some(_)) => "timer: apply",
            State::Live(_) if !self.stream.is_empty() => "replay",
            State::Live(_) => "",
            State::Terminal => "stopped",
        }
    }

    fn begin(&mut self, trigger: Trigger) {
        self.gate.suspend();
        self.refreshed = false;
        self.buffered.clear();
        let stage = if matches!(
            self.state,
            State::Background(_, None) | State::Sync(_, Stage::Reading | Stage::Discard)
        ) {
            Stage::Discard
        } else {
            Stage::Drain
        };
        self.state = State::Sync(trigger, stage);
    }

    pub(super) fn invalidate(&mut self) {
        match self.state {
            State::Sync(..) | State::Live(_) | State::Background(..) => self.begin(Trigger::Reload),
            State::Connecting(_) | State::Terminal => {}
        }
    }

    pub(super) fn install(&mut self, board: Board) {
        let merge = Merge { board, cursor: 0 };
        let trigger = match &mut self.state {
            State::Sync(_, stage @ Stage::Discard) => {
                *stage = Stage::Drain;
                return;
            }
            State::Background(_, snapshot) => {
                *snapshot = Some(merge);
                return;
            }
            State::Terminal => return,
            State::Connecting(_) => Trigger::Connect,
            State::Live(_) => Trigger::Reload,
            State::Sync(trigger, _) => *trigger,
        };
        self.gate.suspend();
        self.refreshed = false;
        self.state = State::Sync(trigger, Stage::Applying(merge));
    }

    pub(super) fn submitted(&mut self, pixel: Pixel) {
        self.unobserved.push(pixel);
    }

    // A delayed HTTP receipt must not overwrite a later WS edit to the same pixel.
    pub(super) fn accepted(&mut self, job: &mut Job, pixel: Pixel) {
        self.touch(job, pixel);
        if self.take_unobserved(pixel) {
            job.observe(pixel);
        }
    }

    fn touch(&mut self, job: &Job, pixel: Pixel) {
        if let State::Background(touched, _) = &mut self.state {
            touched.record(job, pixel);
        }
    }

    pub(super) fn take_unobserved(&mut self, pixel: Pixel) -> bool {
        let position = self
            .unobserved
            .iter()
            .position(|pending| (pending.x, pending.y) == (pixel.x, pixel.y));
        if let Some(index) = position {
            let _removed = self.unobserved.swap_remove(index);
            return true;
        }
        false
    }

    pub(super) fn poll(&mut self, job: &mut Job) -> Action {
        self.refreshed = false;
        let action = self.update(job);
        match action {
            Action::Background | Action::Ready => self.gate.resume(),
            Action::Refresh | Action::Wait => self.gate.suspend(),
            Action::Forbidden | Action::Limited(_) | Action::Disconnected => {
                self.gate.suspend();
                self.state = State::Terminal;
            }
        }
        action
    }

    fn update(&mut self, job: &mut Job) -> Action {
        // Refused handshakes enqueue one terminal event before dropping the sender.
        if matches!(self.state, State::Terminal)
            || (!matches!(self.state, State::Connecting(_)) && self.stream.is_closed())
        {
            return Action::Disconnected;
        }
        if let Some(terminal) = self.receive(job) {
            return terminal;
        }
        self.apply(job);
        self.after_updates(job)
    }

    fn receive(&mut self, job: &mut Job) -> Option<Action> {
        for _ in 0..UPDATE_BUDGET {
            match self.stream.try_recv() {
                Ok(Update::Connected) if matches!(self.state, State::Connecting(_)) => {
                    self.begin(Trigger::Connect);
                }
                Ok(Update::Connected | Update::Reload) => self.invalidate(),
                Ok(Update::Forbidden) => return Some(Action::Forbidden),
                Ok(Update::Limited(wait)) => return Some(Action::Limited(wait)),
                Ok(Update::Pixel(pixel)) => self.pixel(job, pixel),
                Err(TryRecvError::Disconnected) => return Some(Action::Disconnected),
                Err(TryRecvError::Empty) => break,
            }
        }
        None
    }

    fn pixel(&mut self, job: &mut Job, pixel: Pixel) {
        self.touch(job, pixel);
        let _observed = self.take_unobserved(pixel);
        match self.state {
            State::Sync(_, Stage::Reading | Stage::Applying(_) | Stage::Replay) => {
                // Once ordering cannot be preserved, require a new authoritative snapshot.
                if self.buffered.len() == REPLAY_LIMIT {
                    self.invalidate();
                } else {
                    self.buffered.push_back(pixel);
                }
            }
            State::Live(_) | State::Background(..) | State::Sync(_, Stage::Drain) => {
                job.observe(pixel);
            }
            State::Connecting(_) | State::Sync(_, Stage::Discard) | State::Terminal => {}
        }
    }

    fn apply(&mut self, job: &mut Job) {
        if let State::Background(touched, Some(merge)) = &mut self.state
            && self.stream.is_empty()
            && merge.apply_chunk(job, Some(touched))
        {
            self.finish_timer(job);
        }
        if let State::Sync(trigger, Stage::Applying(merge)) = &mut self.state
            && merge.apply_chunk(job, None)
        {
            self.state = State::Sync(*trigger, Stage::Replay);
        }
        if matches!(self.state, State::Sync(_, Stage::Replay)) {
            let count = self.buffered.len().min(REPLAY_BUDGET);
            for pixel in self.buffered.drain(..count) {
                job.observe(pixel);
            }
        }
    }

    fn after_updates(&mut self, job: &Job) -> Action {
        if self.stream.is_closed() {
            return Action::Disconnected;
        }
        if !self.buffered.is_empty() || !self.stream.is_empty() {
            return Action::Wait;
        }
        self.ready_or_refresh(job)
    }

    fn ready_or_refresh(&mut self, job: &Job) -> Action {
        match self.state {
            State::Connecting(started) if started.elapsed() >= CONNECT_TIMEOUT => {
                Action::Disconnected
            }
            State::Sync(_, Stage::Replay) => self.finish_refresh(),
            State::Live(_) if self.review == Review::Requested => {
                self.review = Review::Reading;
                self.start_timer()
            }
            State::Live(started)
                if (!job.complete() || job.watching()) && started.elapsed() >= REFRESH_INTERVAL =>
            {
                self.start_timer()
            }
            State::Live(_) | State::Background(..) => Action::Ready,
            State::Sync(trigger, Stage::Drain) => self.start_read(trigger, job),
            State::Connecting(_) | State::Sync(..) => Action::Wait,
            State::Terminal => Action::Disconnected,
        }
    }

    fn start_timer(&mut self) -> Action {
        self.consecutive_reads = 1;
        self.state = State::Background(Touched::default(), None);
        Action::Background
    }

    fn finish_timer(&mut self, job: &mut Job) {
        // Controls or edits may have arrived while applying the last chunk.
        if !self.stream.is_empty() || self.stream.is_closed() {
            return;
        }
        if self.review == Review::Reading {
            self.review = Review::Complete;
        }
        job.reconcile_exhausted();
        self.consecutive_reads = 0;
        self.state = State::Live(Instant::now());
    }

    fn start_read(&mut self, trigger: Trigger, job: &Job) -> Action {
        if self.consecutive_reads >= MAX_INTERRUPTED_READS {
            return Action::Disconnected;
        }
        if job.pending() != 0 {
            return Action::Wait;
        }
        self.consecutive_reads = self.consecutive_reads.saturating_add(1);
        self.state = State::Sync(trigger, Stage::Reading);
        Action::Refresh
    }

    fn finish_refresh(&mut self) -> Action {
        self.consecutive_reads = 0;
        self.refreshed = true;
        self.review = Review::Idle;
        self.state = State::Live(Instant::now());
        Action::Ready
    }
}

impl Merge {
    fn apply_chunk(&mut self, job: &mut Job, touched: Option<&Touched>) -> bool {
        let count = job.saved().pixels.len();
        let end = self.cursor.saturating_add(TARGET_BUDGET).min(count);
        for index in self.cursor..end {
            if let Some(target) = job.pixel(index)
                && let Some(offset) = self.board.index(target.x, target.y)
                && !touched.is_some_and(|edits| edits.contains(offset))
                && let Some(&rgb) = self.board.rgb.get(offset)
            {
                job.observe(Pixel { rgb, ..target });
            }
        }
        self.cursor = end;
        end == count
    }
}
