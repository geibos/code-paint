//! Keep inspecting WS controls during a snapshot, but replay pixel edits only after it.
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
    Ready,
    Forbidden,
    Limited(Duration),
    Disconnected,
}

#[derive(Clone, Copy)]
enum Trigger {
    Connect,
    Reload,
    Timer,
    Conflict,
}

enum Stage {
    Drain,
    Reading,
    Applying(Board, usize),
    Replay,
}

enum State {
    Connecting(Instant),
    Sync(Trigger, Stage),
    // A hard invalidation superseded the only outstanding HTTP request.
    Discarding,
    Live(Instant),
    Terminal,
}

pub(super) struct Feed {
    gate: Gate,
    stream: Receiver<Update>,
    state: State,
    buffered: VecDeque<Pixel>,
    refreshed: bool,
    consecutive_reads: u8,
    unobserved: Vec<Pixel>,
}

impl Trigger {
    const fn replay_label(self) -> &'static str {
        match self {
            Self::Connect => "connect: replay",
            Self::Reload => "reload: replay",
            Self::Timer => "timer: replay",
            Self::Conflict => "409: replay",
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
            consecutive_reads: 0,
            unobserved: Vec::new(),
        }
    }

    pub(super) const fn gate(&self) -> &Gate {
        &self.gate
    }

    // A notification not inspected yet could be a reload, even behind a burst of pixels.
    pub(super) fn can_compute(&self) -> bool {
        matches!(
            self.state,
            State::Sync(Trigger::Timer | Trigger::Conflict, _)
        ) && self.stream.is_empty()
            && !self.stream.is_closed()
    }

    pub(super) fn request_refresh(&mut self) {
        if matches!(self.state, State::Live(_)) {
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
        match self.state {
            State::Connecting(_) => "connect: ws",
            State::Sync(Trigger::Connect, Stage::Drain) => "connect: drain",
            State::Sync(Trigger::Connect, Stage::Reading) => "connect: read",
            State::Sync(Trigger::Connect, Stage::Applying(..)) => "connect: apply",
            State::Sync(Trigger::Reload, Stage::Drain) => "reload: drain",
            State::Sync(Trigger::Reload, Stage::Reading) => "reload: read",
            State::Sync(Trigger::Reload, Stage::Applying(..)) => "reload: apply",
            State::Sync(Trigger::Timer, Stage::Drain) => "timer: drain",
            State::Sync(Trigger::Timer, Stage::Reading) => "timer: read",
            State::Sync(Trigger::Timer, Stage::Applying(..)) => "timer: apply",
            State::Sync(Trigger::Conflict, Stage::Drain) => "409: drain",
            State::Sync(Trigger::Conflict, Stage::Reading) => "409: read",
            State::Sync(Trigger::Conflict, Stage::Applying(..)) => "409: apply",
            State::Sync(trigger, Stage::Replay) => trigger.replay_label(),
            State::Discarding => "reload: discard",
            State::Live(_) if !self.stream.is_empty() => "replay",
            State::Live(_) => "",
            State::Terminal => "stopped",
        }
    }

    fn begin(&mut self, trigger: Trigger) {
        self.gate.suspend();
        self.refreshed = false;
        self.buffered.clear();
        self.state = State::Sync(trigger, Stage::Drain);
    }

    pub(super) fn invalidate(&mut self) {
        match self.state {
            State::Sync(_, Stage::Reading) => {
                self.buffered.clear();
                self.state = State::Discarding;
            }
            State::Sync(..) | State::Live(_) => self.begin(Trigger::Reload),
            State::Connecting(_) | State::Discarding | State::Terminal => {}
        }
    }

    pub(super) fn install(&mut self, board: Board) {
        let trigger = match self.state {
            State::Discarding => {
                self.begin(Trigger::Reload);
                return;
            }
            State::Terminal => return,
            State::Connecting(_) => Trigger::Connect,
            State::Live(_) => Trigger::Reload,
            State::Sync(trigger, _) => trigger,
        };
        self.gate.suspend();
        self.refreshed = false;
        self.state = State::Sync(trigger, Stage::Applying(board, 0));
    }

    pub(super) fn submitted(&mut self, pixel: Pixel) {
        self.unobserved.push(pixel);
    }

    // A delayed HTTP receipt must not overwrite a later WS edit to the same pixel.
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
            Action::Ready => self.gate.resume(),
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
        if let State::Live(started) = self.state
            && started.elapsed() >= REFRESH_INTERVAL
        {
            self.begin(Trigger::Timer);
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
        let _observed = self.take_unobserved(pixel);
        match self.state {
            State::Sync(_, Stage::Reading | Stage::Applying(..) | Stage::Replay) => {
                // Once ordering cannot be preserved, require a new authoritative snapshot.
                if self.buffered.len() == REPLAY_LIMIT {
                    self.invalidate();
                } else {
                    self.buffered.push_back(pixel);
                }
            }
            State::Live(_) | State::Sync(_, Stage::Drain) => job.observe(pixel),
            State::Connecting(_) | State::Discarding | State::Terminal => {}
        }
    }

    fn apply(&mut self, job: &mut Job) {
        if let State::Sync(trigger, Stage::Applying(board, cursor)) = &mut self.state
            && apply_chunk(job, board, cursor)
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
        match self.state {
            State::Connecting(started) if started.elapsed() >= CONNECT_TIMEOUT => {
                Action::Disconnected
            }
            State::Sync(_, Stage::Replay) => self.finish_refresh(),
            State::Live(_) => Action::Ready,
            State::Sync(trigger, Stage::Drain) => self.start_read(trigger, job),
            State::Connecting(_) | State::Sync(..) | State::Discarding => Action::Wait,
            State::Terminal => Action::Disconnected,
        }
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
        self.state = State::Live(Instant::now());
        Action::Ready
    }
}

fn apply_chunk(job: &mut Job, board: &Board, cursor: &mut usize) -> bool {
    let count = job.saved().pixels.len();
    let end = cursor.saturating_add(TARGET_BUDGET).min(count);
    for index in *cursor..end {
        if let Some(target) = job.pixel(index)
            && let Some(rgb) = board
                .index(target.x, target.y)
                .and_then(|offset| board.rgb.get(offset))
        {
            job.observe(Pixel {
                rgb: *rgb,
                ..target
            });
        }
    }
    *cursor = end;
    end == count
}
