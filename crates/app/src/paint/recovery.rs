//! A lost GET can be retried independently. A lost POST cannot: leave the
//! durable intent pending until a fresh board and the subsequent WS edits agree.
use super::{BlockFlag, Pipeline, Runtime, operation_label};
use anyhow::{Context as _, Error, Result};
use canvas::{orderly_shutdown, transport_failure};
use engine::{Job, Operation};
use model::{PaintLane, Phase, Snapshot};
use std::{
    collections::{BTreeSet, VecDeque},
    time::{Duration, Instant},
};

const MAX_FAULTS: usize = 1024;
const PRICE_DELAY: Duration = Duration::from_millis(500);
type Retry = (Instant, usize, PaintLane);

#[derive(Clone, Copy)]
pub(super) enum Interruption {
    Rotation,
    Fault(&'static str),
}

#[derive(Default)]
pub(super) struct Recovery {
    prices: VecDeque<Retry>,
    retried: BTreeSet<usize>,
    waiting_rework: usize,
}

impl Recovery {
    pub(super) fn priced(&mut self, index: usize) {
        let _ = self.retried.remove(&index);
    }

    pub(super) fn waiting(&self) -> usize {
        self.prices.len()
    }

    fn postpone(&mut self, index: usize, now: Instant, lane: PaintLane) -> bool {
        if self.retried.len() >= MAX_FAULTS || !self.retried.insert(index) {
            return false;
        }
        if lane == PaintLane::Rework {
            self.waiting_rework = self.waiting_rework.saturating_add(1);
        }
        self.prices.push_back((now, index, lane));
        true
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Delayed work stays within the ordinary pricing admission budget"
)]
impl Pipeline {
    /// Include delayed GETs in a freshly reported job, never in the HTTP occupancy.
    pub(crate) fn report_retries(&self, view: &mut Snapshot) {
        let waiting = self.recovery.waiting();
        let rework = self.recovery.waiting_rework;
        view.queued = view.queued.saturating_add(waiting);
        view.unpriced.initial = view
            .unpriced
            .initial
            .saturating_add(waiting.saturating_sub(rework));
        view.unpriced.rework = view.unpriced.rework.saturating_add(rework);
    }

    pub(super) fn retry_price(
        &mut self,
        job: &mut Job,
        blocked: Option<BlockFlag>,
        now: Instant,
    ) -> bool {
        let Some(&(since, index, lane)) = self.recovery.prices.front() else {
            return false;
        };
        if now.saturating_duration_since(since) < PRICE_DELAY {
            return false;
        }
        let _ = self.recovery.prices.pop_front();
        if lane == PaintLane::Rework {
            self.recovery.waiting_rework = self.recovery.waiting_rework.saturating_sub(1);
        }
        if job.skip_matching(index) {
            self.recovery.priced(index);
        } else {
            self.schedule_quote(job, index, blocked);
        }
        true
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Transport faults are separate from explicit HTTP refusal handling"
)]
impl Runtime {
    pub(super) fn transient(
        &mut self,
        operation: Operation,
        index: usize,
        error: &Error,
    ) -> Result<()> {
        let Some(reason) = transport_failure(error).filter(|_| self.view.phase == Phase::Running)
        else {
            return self.request_failed(operation, error);
        };
        if matches!(operation, Operation::Config | Operation::Board) {
            return self.request_failed(operation, error);
        }
        let interruption = if orderly_shutdown(error) {
            Interruption::Rotation
        } else {
            Interruption::Fault(reason)
        };
        self.interrupted(operation, index, interruption)
    }

    pub(super) fn interrupted(
        &mut self,
        operation: Operation,
        index: usize,
        interruption: Interruption,
    ) -> Result<()> {
        let now = Instant::now();
        let reason = self.interrupt_window(operation, interruption, now)?;
        self.view.http.last_problem = format!("{} · {reason}", operation_label(operation));
        if operation == Operation::Pricing {
            return self.delay_price(index, now, interruption);
        }
        self.uncertain(index)?;
        self.view.errors = self.view.errors.saturating_add(1);
        Ok(())
    }

    fn interrupt_window(
        &mut self,
        operation: Operation,
        interruption: Interruption,
        now: Instant,
    ) -> Result<&'static str> {
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        let (window, label) = match operation {
            Operation::Pricing => (&mut pipe.window, "GET price"),
            Operation::Publish => (&mut pipe.posts, "POST"),
            Operation::Board | Operation::Config => anyhow::bail!("Expected a pixel request"),
        };
        match interruption {
            Interruption::Rotation => {
                window.rotate(now);
                Ok("h2 goaway")
            }
            Interruption::Fault(cause) => {
                window.transport_fault(now, cause).record(self, label);
                Ok(cause)
            }
        }
    }

    fn delay_price(
        &mut self,
        index: usize,
        now: Instant,
        interruption: Interruption,
    ) -> Result<()> {
        let lane = self
            .job
            .as_ref()
            .and_then(|job| job.paint_lane(index))
            .context("Unknown GET target")?;
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        if pipe.recovery.postpone(index, now, lane) {
            self.view.errors = self.view.errors.saturating_add(1);
            return Ok(());
        }
        let exhausted = format!("{} · retry exhausted", self.view.http.last_problem);
        match interruption {
            Interruption::Rotation => self.rotate_connection(&exhausted),
            Interruption::Fault(_) => self.backoff(&exhausted, None),
        }
    }

    pub(super) fn rotate_connection(&mut self, reason: &str) -> Result<()> {
        let limits = self
            .pipeline
            .as_ref()
            .map(|pipe| (pipe.window.limit(), pipe.posts.limit()));
        self.backoff(reason, None)?;
        self.rotation_limits = limits;
        Ok(())
    }

    fn uncertain(&mut self, index: usize) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        let pixel = job.pixel(index).context("Unknown pending point")?;
        let _ = pipe.feed.take_unobserved(pixel);
        job.defer_intent(index);
        pipe.feed.uncertain(index);
        Ok(())
    }
}
