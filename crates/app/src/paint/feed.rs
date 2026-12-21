//! The bounded WS receiver is also the ordered replay buffer during an HTTP read.
use super::gate::Gate;
use canvas::Update;
use core::time::Duration;
use engine::Job;
use model::{Board, Pixel};
use std::time::Instant;
use tokio::sync::mpsc::{Receiver, error::TryRecvError};

#[cfg(test)]
mod tests;

const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_INTERRUPTED_READS: u8 = 3;
const UPDATE_BUDGET: usize = 1024;
const TARGET_BUDGET: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Action {
    Wait,
    Refresh,
    Ready,
    Forbidden,
    Limited(Duration),
    Disconnected,
}

enum State {
    Connecting(Instant),
    Invalid,
    Reading,
    Applying(Board, usize),
    Live(Instant),
}

pub(super) struct Feed {
    gate: Gate,
    stream: Receiver<Update>,
    state: State,
    consecutive_reads: u8,
    unobserved: Vec<Pixel>,
}

impl Feed {
    pub(super) fn new(stream: Receiver<Update>) -> Self {
        let gate = Gate::default();
        gate.suspend();
        Self {
            gate,
            stream,
            state: State::Connecting(Instant::now()),
            consecutive_reads: 0,
            unobserved: Vec::new(),
        }
    }

    pub(super) const fn gate(&self) -> &Gate {
        &self.gate
    }

    pub(super) fn invalidate(&mut self) {
        self.gate.suspend();
        self.state = State::Invalid;
    }

    pub(super) fn install(&mut self, board: Board) {
        self.gate.suspend();
        self.state = State::Applying(board, 0);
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
        let action = self.update(job);
        if action == Action::Ready {
            self.gate.resume();
        } else {
            self.gate.suspend();
        }
        action
    }

    fn update(&mut self, job: &mut Job) -> Action {
        // Refused handshakes enqueue one terminal event before dropping the sender.
        if matches!(self.state, State::Connecting(_)) {
            return self.replay(job);
        }
        if self.stream.is_closed() {
            return Action::Disconnected;
        }
        match &mut self.state {
            State::Reading => return Action::Wait,
            State::Applying(board, cursor) => {
                if !apply_chunk(job, board, cursor) {
                    return Action::Wait;
                }
                self.state = State::Live(Instant::now());
            }
            State::Live(started) if started.elapsed() >= REFRESH_INTERVAL => self.invalidate(),
            State::Connecting(_) | State::Invalid | State::Live(_) => {}
        }
        self.replay(job)
    }

    fn replay(&mut self, job: &mut Job) -> Action {
        for _ in 0..UPDATE_BUDGET {
            match self.stream.try_recv() {
                Ok(Update::Connected | Update::Reload) => self.invalidate(),
                Ok(Update::Forbidden) => return Action::Forbidden,
                Ok(Update::Limited(wait)) => return Action::Limited(wait),
                Ok(Update::Pixel(pixel)) => {
                    let _observed = self.take_unobserved(pixel);
                    job.observe(pixel);
                }
                Err(TryRecvError::Disconnected) => return Action::Disconnected,
                Err(TryRecvError::Empty) => return self.caught_up(job),
            }
        }
        Action::Wait
    }

    fn caught_up(&mut self, job: &Job) -> Action {
        match self.state {
            State::Connecting(started) if started.elapsed() >= CONNECT_TIMEOUT => {
                Action::Disconnected
            }
            State::Live(_) => {
                self.consecutive_reads = 0;
                Action::Ready
            }
            State::Invalid if self.consecutive_reads >= MAX_INTERRUPTED_READS => {
                Action::Disconnected
            }
            State::Invalid if job.pending() == 0 => {
                self.consecutive_reads = self.consecutive_reads.saturating_add(1);
                self.state = State::Reading;
                Action::Refresh
            }
            State::Connecting(_) | State::Reading | State::Applying(..) | State::Invalid => {
                Action::Wait
            }
        }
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
