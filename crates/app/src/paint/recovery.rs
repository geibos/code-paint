//! A lost GET can be retried independently. A lost POST cannot: leave the
//! durable intent pending until a fresh board and the subsequent WS edits agree.
use super::{BlockFlag, Pipeline, Runtime, operation_label};
use anyhow::{Context as _, Error, Result};
use canvas::transport_failure;
use engine::{Job, Operation};
use model::Phase;
use std::{
    collections::{BTreeSet, VecDeque},
    time::{Duration, Instant},
};

const MAX_FAULTS: usize = 1024;
const PRICE_DELAY: Duration = Duration::from_millis(500);
type Retry = (Instant, usize);

#[derive(Default)]
pub(super) struct Recovery {
    prices: VecDeque<Retry>,
    retried: BTreeSet<usize>,
    unknown: Vec<usize>,
    first: Option<Instant>,
}

impl Recovery {
    pub(super) fn priced(&mut self, index: usize) {
        let _ = self.retried.remove(&index);
    }

    pub(super) fn waiting(&self) -> usize {
        self.prices.len()
    }

    fn postpone(&mut self, index: usize, now: Instant) -> bool {
        if self.retried.len() >= MAX_FAULTS || !self.retried.insert(index) {
            return false;
        }
        self.prices.push_back((now, index));
        true
    }

    pub(super) fn due(&self) -> bool {
        self.unknown.len() >= MAX_FAULTS
            || self
                .first
                .is_some_and(|time| time.elapsed() >= Duration::from_secs(1))
    }

    pub(super) fn reconcile(&mut self, job: &mut Job) {
        self.first = None;
        for index in self.unknown.drain(..) {
            job.confirm_miss(index);
        }
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Delayed work stays within the ordinary pricing admission budget"
)]
impl Pipeline {
    pub(super) fn retry_price(
        &mut self,
        job: &mut Job,
        blocked: Option<BlockFlag>,
        now: Instant,
    ) -> bool {
        let Some(&(since, index)) = self.recovery.prices.front() else {
            return false;
        };
        if now.saturating_duration_since(since) < PRICE_DELAY {
            return false;
        }
        let _ = self.recovery.prices.pop_front();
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
        let label = operation_label(operation);
        self.view.http.last_problem = format!("{label} · {reason}");
        let now = Instant::now();
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        match operation {
            Operation::Pricing => {
                pipe.window.transport_fault(now);
                if !pipe.recovery.postpone(index, now) {
                    return self.backoff(&format!("Price · {reason} · retry exhausted"), None);
                }
            }
            Operation::Publish => self.uncertain(index, now)?,
            Operation::Board | Operation::Config => return self.request_failed(operation, error),
        }
        self.view.errors = self.view.errors.saturating_add(1);
        Ok(())
    }

    fn uncertain(&mut self, index: usize, now: Instant) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        pipe.posts.transport_fault(now);
        let pixel = job.pixel(index).context("Unknown pending point")?;
        let _ = pipe.feed.take_unobserved(pixel);
        job.defer_intent(index);
        pipe.recovery.unknown.push(index);
        let _ = pipe.recovery.first.get_or_insert(now);
        Ok(())
    }
}
