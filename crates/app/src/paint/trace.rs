use super::{Action, Runtime};
use core::fmt::Write as _;
use std::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Cause {
    pub label: &'static str,
    pub serial: u64,
    pub counts: (usize, usize),
}

impl Cause {
    fn start(self) -> String {
        let mut line = format!("Sync start · {}", self.label);
        let (conflicts, uncertain) = self.counts;
        if conflicts > 0 || uncertain > 0 {
            let _ = write!(line, " · 409={conflicts} uncertain={uncertain}");
        }
        line
    }
}

pub(super) struct Trace {
    cause: Cause,
    start: Instant,
    backlog: Option<Instant>,
}

impl Trace {
    fn end(self, outcome: &str) -> String {
        let millis = self.start.elapsed().as_secs_f64() * 1_000.0;
        format!("Sync {outcome} · {millis:.2} ms · {}", self.cause.label)
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Keep the event timeline separate from synchronization policy"
)]
impl Runtime {
    pub(crate) fn begin_sync(&mut self) {
        if let Some(reason) = self.next_sync.take()
            && self.recovering
            && let Some(pipe) = &mut self.pipeline
        {
            pipe.feed.set_connection_reason(reason);
        }
        self.trace_sync(Action::Wait);
    }

    pub(super) fn trace_sync(&mut self, action: Action) {
        self.backlog_event(action);
        match action {
            Action::Limited(_) => self.end_sync("HTTP 429"),
            Action::Forbidden => self.end_sync("HTTP 403"),
            Action::Disconnected => self.end_sync("disconnected"),
            Action::Refresh | Action::Background | Action::Wait | Action::Ready => {
                self.sync_transition(action);
            }
        }
    }

    fn sync_transition(&mut self, action: Action) {
        let Some(pipe) = &self.pipeline else { return };
        let next = pipe.feed.activity(action);
        let current = pipe.trace.as_ref().map(|span| span.cause);
        if next == current {
            return;
        }
        let replaced = next.is_some() && action != Action::Background;
        self.end_sync(if replaced { "superseded" } else { "done" });
        if let Some(cause) = next
            && let Some(active) = &mut self.pipeline
        {
            active.trace = Some(Trace {
                cause,
                start: Instant::now(),
                backlog: None,
            });
            self.event(cause.start());
        }
    }

    fn backlog_event(&mut self, action: Action) {
        let Some(pipe) = &mut self.pipeline else {
            return;
        };
        let blocked = action == Action::Wait && pipe.feed.background_active();
        let Some(span) = pipe.trace.as_mut() else {
            return;
        };
        match (blocked, span.backlog) {
            (true, None) => {
                span.backlog = Some(Instant::now());
                self.event("Sync start · barrier · WS backlog");
            }
            (false, Some(start)) => {
                span.backlog = None;
                let millis = start.elapsed().as_secs_f64() * 1_000.0;
                self.event(format!("Sync done · {millis:.2} ms · barrier · WS backlog"));
            }
            _ => {}
        }
    }

    pub(super) fn end_sync(&mut self, outcome: &str) {
        self.backlog_event(Action::Ready);
        if let Some(span) = self.pipeline.as_mut().and_then(|pipe| pipe.trace.take()) {
            self.event(span.end(outcome));
        }
    }
}
