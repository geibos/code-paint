use super::{Filter, epoch_ms};
use engine::{HttpOutcome, Operation, RequestTiming};
use serde::Serialize;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::sync::Mutex;

pub(super) const CAPACITY: usize = 4096;

#[derive(Clone, Copy, Serialize)]
pub(crate) struct Call {
    at_ms: u64,
    generation: u64,
    operation: &'static str,
    status: Option<u16>,
    failure: Option<&'static str>,
    start_ms: f64,
    service_ms: f64,
    delivery_ms: f64,
}

impl Call {
    pub(crate) fn new(
        operation: Operation,
        timing: RequestTiming,
        outcome: HttpOutcome,
        failure: Option<&'static str>,
    ) -> Self {
        let status = match outcome {
            HttpOutcome::Success => Some(200),
            HttpOutcome::Status(code) => Some(code),
            HttpOutcome::Failed => None,
        };
        Self {
            at_ms: epoch_ms(),
            generation: 0,
            operation: label(operation),
            status,
            failure,
            start_ms: timing.start.as_secs_f64() * 1_000.0,
            service_ms: timing.service.as_secs_f64() * 1_000.0,
            delivery_ms: timing.delivery.as_secs_f64() * 1_000.0,
        }
    }
}

const fn label(operation: Operation) -> &'static str {
    match operation {
        Operation::Pricing => "GET price",
        Operation::Publish => "POST",
        Operation::Config => "GET config",
        Operation::Board => "GET RGB",
    }
}

#[derive(Default)]
pub(crate) struct Recorder {
    all: Ring,
    problems: Ring,
}

#[derive(Default)]
struct Ring {
    calls: Mutex<VecDeque<Call>>,
    dropped: AtomicU64,
}

#[derive(Serialize)]
pub(super) struct Tail {
    dropped: u64,
    requests: Vec<Call>,
}

impl Recorder {
    pub(crate) fn push(&self, generation: u64, mut call: Call) {
        call.generation = generation;
        self.all.push(call);
        if call.status != Some(200) {
            self.problems.push(call);
        }
    }

    pub(super) async fn tail(&self, limit: usize, filter: &Filter) -> Tail {
        let ring = if filter.problems {
            &self.problems
        } else {
            &self.all
        };
        ring.tail(limit).await
    }
}

impl Ring {
    fn push(&self, call: Call) {
        // A slow external reader must never hold up the coordinator.
        let Ok(mut calls) = self.calls.try_lock() else {
            let _ = self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if calls.len() == CAPACITY {
            let _old = calls.pop_front();
        }
        calls.push_back(call);
    }

    async fn tail(&self, limit: usize) -> Tail {
        let calls = self.calls.lock().await;
        let skip = calls.len().saturating_sub(limit);
        let requests = calls.iter().skip(skip).copied().collect();
        drop(calls);
        Tail {
            dropped: self.dropped.load(Ordering::Relaxed),
            requests,
        }
    }
}
