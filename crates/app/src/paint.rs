//! Bounded asynchronous work. Only this coordinator module can publish a pixel.
use crate::runtime::Runtime;
use anyhow::{Context as _, Error, Result, ensure};
use canvas::{Client, Config, Reply, forbidden, retry_after};
use cluster::Link;
use core::time::Duration;
use engine::{Job, Solution};
use feed::{Action, Feed};
use gate::{BlockFlag, Gate};
use journal::Done;
pub(crate) use journal::{Journal, Saved};
use model::{Board, Challenge, Phase};
use std::{collections::VecDeque, future::pending, mem, time::Instant};
use storage::Mark;
use tokio::{task::JoinSet, time::timeout};

mod feed;
mod gate;
mod journal;
#[cfg(test)]
mod tests;

const PRICE_WINDOW: usize = 16;
const WRITE_WINDOW: usize = 8;
const VERIFY_WINDOW: usize = 2;
const BUFFER: usize = 128;
const MAX_RETRIES: u32 = 4;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

type Snapshot = (Config, Board);

#[expect(
    clippy::partial_pub_fields,
    reason = "Manual retry reuses the client's dry board but never the previous pass's queues"
)]
pub(crate) struct Pipeline {
    feed: Feed,
    pub client: Client,
    gate: Gate,
    requests: JoinSet<Report>,
    writes: JoinSet<Receipt>,
    candidates: VecDeque<Solution>,
    verified: VecDeque<Solution>,
    logging: Vec<Solution>,
    approved: Vec<Solution>,
    pricing: usize,
    verifying: usize,
}

enum Report {
    Quote(usize, Duration, Result<Challenge>),
    Verified(Solution, bool),
    Refresh(Result<Snapshot>),
}

enum Receipt {
    Unsent(usize),
    Sent {
        solution: Solution,
        duration: Duration,
        response: Result<Reply>,
    },
}

pub(crate) struct Ready(Completion);

enum Completion {
    Write(Receipt),
    Work(Report),
}

impl Pipeline {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            feed: Feed::new(client.listen()),
            client,
            gate: Gate::default(),
            requests: JoinSet::new(),
            writes: JoinSet::new(),
            candidates: VecDeque::new(),
            verified: VecDeque::new(),
            logging: Vec::new(),
            approved: Vec::new(),
            pricing: 0,
            verifying: 0,
        }
    }

    /// cancel-safe: yes; `JoinSet::join_next` leaves every unreceived completion queued.
    pub(crate) async fn next(source: Option<&mut Self>) -> Result<Ready> {
        let Some(pipeline) = source else {
            return pending().await;
        };
        tokio::select! {
            biased;
            Some(write)=pipeline.writes.join_next()=>Ok(Ready(Completion::Write(write?))),
            Some(report)=pipeline.requests.join_next()=>Ok(Ready(Completion::Work(report?))),
            else=>pending().await,
        }
    }

    pub(crate) const fn pricing(&self) -> usize {
        self.pricing
    }

    pub(crate) fn verify(&mut self, candidate: Solution) {
        self.candidates.push_back(candidate);
    }

    fn check_proofs(&mut self) {
        // A proof can cost up to 64 MiB. Do not submit an entire LAN batch to the blocking pool.
        for _ in self.verifying..VERIFY_WINDOW {
            let Some(candidate) = self.candidates.pop_front() else {
                break;
            };
            self.verifying = self.verifying.saturating_add(1);
            let _task = self.requests.spawn_blocking(move || {
                Report::Verified(candidate, compute::verify(&candidate.work, candidate.nonce))
            });
        }
    }

    fn capacity(&self, job: &Job) -> usize {
        BUFFER
            .saturating_sub(job.available())
            .saturating_sub(job.leased())
            .saturating_sub(self.requests.len())
            .saturating_sub(self.writes.len())
            .saturating_sub(self.candidates.len())
            .saturating_sub(self.verified.len())
            .saturating_sub(self.logging.len())
            .saturating_sub(self.approved.len())
    }

    fn prefetch(&mut self, job: &mut Job) {
        // A stalled disk may delay the next drain. Service work already admitted
        // but do not keep pulling new points from the entire frozen image.
        if job.dirty() >= BUFFER {
            return;
        }
        let count = PRICE_WINDOW
            .saturating_sub(self.pricing)
            .min(self.capacity(job));
        for index in job.fetch(count) {
            let Some(pixel) = job.pixel(index) else {
                continue;
            };
            let client = self.client.clone();
            self.pricing = self.pricing.saturating_add(1);
            let _task = self.requests.spawn(async move {
                let started = Instant::now();
                let quote = client.challenge(pixel).await;
                Report::Quote(index, started.elapsed(), quote)
            });
        }
    }

    fn refresh(&mut self) {
        let client = self.client.clone();
        let _task = self
            .requests
            .spawn(async move { Report::Refresh(client.snapshot().await) });
    }

    fn submit(&mut self, solution: Solution, author: String, blocked: Option<BlockFlag>) {
        let client = self.client.clone();
        let gate = self.gate.clone();
        let work = solution.work;
        self.feed.submitted(work.pixel);
        let _task = self.writes.spawn(async move {
            let started = Instant::now();
            let request = client.paint(work.pixel, work.challenge, solution.nonce, &author);
            let Some(response) = gate.start(blocked, request).await else {
                return Receipt::Unsent(solution.index);
            };
            Receipt::Sent {
                solution,
                duration: started.elapsed(),
                response,
            }
        });
    }

    fn batch(&mut self, job: &mut Job) -> Vec<Solution> {
        let mut selected = Vec::new();
        for _ in self.writes.len()..WRITE_WINDOW {
            let Some(solution) = self.verified.pop_front() else {
                break;
            };
            if solution.work.generation == job.generation() && !job.skip_matching(solution.index) {
                selected.push(solution);
            }
        }
        selected
    }

    fn approve(&mut self) {
        if !self.logging.is_empty() {
            self.approved = mem::take(&mut self.logging);
        }
    }

    fn publish(&mut self, job: &mut Job, link: Option<&Link>) {
        // A refresh or a WS edit could have arrived during the commit.
        for solution in mem::take(&mut self.approved) {
            if solution.work.generation == job.generation() && !job.skip_matching(solution.index) {
                job.intent_logged(solution.index);
                self.submit(
                    solution,
                    job.saved().author.clone(),
                    link.map(Link::block_flag),
                );
            }
        }
    }

    fn withdraw(&mut self, job: &mut Job) {
        // Even a still-running commit can land after Stop. Its compensating
        // changes are serialized behind it, never ahead of it.
        for solution in self.logging.drain(..).chain(self.approved.drain(..)) {
            job.intent_logged(solution.index);
            job.transition(solution.index, Mark::Open);
        }
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Runtime's coordinator pipeline is separate from UI and LAN lifecycle methods"
)]
impl Runtime {
    pub(crate) fn committed(&mut self, done: Result<Done>) -> Result<()> {
        let saved = match self.store.accept(done?) {
            Ok(saved) => saved,
            Err(error) => {
                self.journal_failed(&error);
                return Ok(());
            }
        };
        match saved {
            Saved::Progress => {
                if let Some(pipe) = &mut self.pipeline {
                    pipe.approve();
                }
            }
            Saved::Loaded(checkpoint) => return self.loaded(*checkpoint),
            Saved::Replaced(launch) => return self.replaced(*launch),
            Saved::Completed => self.pass_finished(),
            Saved::Cleared => self.cleared(),
        }
        self.tick()
    }

    fn journal_failed(&mut self, error: &Error) {
        // Detach the failed pass before cancellation can stage any more marks.
        // Keep only the pipeline until outstanding HTTP limits have been read.
        let _failed = self.job.take();
        self.cancel_publications();
        self.cancel_leases();
        self.abort_preview();
        self.pending_resume = None;
        self.active_since = None;
        if !self.drain_writes() {
            self.pipeline = None;
        }
        if self.view.coordinator && !self.conflict {
            self.view.phase = Phase::Stopped;
        }
        self.view.errors = self.view.errors.saturating_add(1);
        self.status(format!("Local journal failed: {error:#}"));
    }

    pub(crate) fn progress(&mut self, ready: Ready) -> Result<()> {
        match ready.0 {
            Completion::Write(receipt) => self.record_receipt(receipt)?,
            Completion::Work(report) => self.handle_report(report)?,
        }
        self.tick()
    }

    pub(crate) fn tick(&mut self) -> Result<()> {
        self.expire();
        if !self.view.coordinator {
            return Ok(());
        }
        self.collect_receipts()?;
        if self.view.phase != Phase::Running {
            return self.recover();
        }
        self.collect_reports()?;
        if self.view.phase != Phase::Running {
            return Ok(());
        }
        self.synchronize()?;
        if self.view.synced && self.view.phase == Phase::Running && !self.blocked() {
            self.advance()?;
        }
        self.flush()
    }

    fn recover(&mut self) -> Result<()> {
        if self.drain_writes()
            || self.conflict
            || self.pending_resume.is_some()
            || self.view.phase != Phase::Paused
        {
            return Ok(());
        }
        if self
            .pause_until
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            self.pause_until = None;
            self.recovering = true;
            if let Err(error) = self.prepare_saved() {
                self.pause(Phase::Stopped)?;
                self.status(format!("Cannot recover: {error:#}"));
            }
        }
        Ok(())
    }

    fn synchronize(&mut self) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        let action = pipe.feed.poll(job);
        self.view.synced = action == Action::Ready;
        match action {
            Action::Disconnected => {
                self.view.reconnects = self.view.reconnects.saturating_add(1);
                self.backoff("Canvas stream disconnected", None)?;
            }
            Action::Forbidden => self.stop_canvas("Canvas WebSocket forbidden (HTTP 403)")?,
            Action::Limited(wait) => self.backoff("Canvas WebSocket rate limit", Some(wait))?,
            Action::Refresh => pipe.refresh(),
            Action::Wait | Action::Ready => {}
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        if job.complete() {
            return self.complete_pass();
        }
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        pipe.publish(job, self.link.as_ref());
        if !self.store.busy() {
            pipe.logging = pipe.batch(job);
        }
        pipe.check_proofs();
        pipe.prefetch(job);
        self.distribute();
        Ok(())
    }

    fn collect_reports(&mut self) -> Result<()> {
        while let Some(response) = self
            .pipeline
            .as_mut()
            .and_then(|pipe| pipe.requests.try_join_next())
        {
            self.handle_report(response?)?;
            if self.view.phase != Phase::Running {
                break;
            }
        }
        Ok(())
    }

    fn handle_report(&mut self, report: Report) -> Result<()> {
        match report {
            Report::Quote(index, duration, quote) => self.quote(index, duration, quote),
            Report::Verified(solution, true) => self.verified(solution),
            Report::Verified(solution, false) => self.reject_proof(solution),
            Report::Refresh(snapshot) => self.reload(snapshot),
        }
    }

    fn quote(&mut self, index: usize, duration: Duration, quote: Result<Challenge>) -> Result<()> {
        self.metrics.api(duration, false);
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        pipe.pricing = pipe.pricing.saturating_sub(1);
        match quote {
            Ok(_) if self.view.phase != Phase::Running => Ok(()),
            Ok(price) => {
                self.view.kib = price.kib;
                self.job
                    .as_mut()
                    .context("Missing job")?
                    .offer(index, price);
                Ok(())
            }
            Err(error) => self.request_failed(&error),
        }
    }

    fn verified(&mut self, solution: Solution) -> Result<()> {
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        pipe.verifying = pipe.verifying.saturating_sub(1);
        pipe.verified.push_back(solution);
        Ok(())
    }

    fn check_finished(&mut self) -> Result<()> {
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        pipe.verifying = pipe.verifying.saturating_sub(1);
        Ok(())
    }

    fn reject_proof(&mut self, solution: Solution) -> Result<()> {
        self.check_finished()?;
        let job = self.job.as_mut().context("Missing job")?;
        job.transition(solution.index, Mark::Unresolved);
        self.view.errors = self.view.errors.saturating_add(1);
        self.log("Rejected invalid worker proof");
        Ok(())
    }

    fn reload(&mut self, snapshot: Result<Snapshot>) -> Result<()> {
        let (config, board) = match snapshot {
            Ok(pair) => pair,
            Err(error) => return self.request_failed(&error),
        };
        let job = self.job.as_ref().context("Missing job")?;
        if config.read_only
            || config.ends_at != job.saved().ends_at
            || (board.width, board.height) != job.saved().board_size
        {
            return self.stop_canvas("Canvas closed or changed · review placement");
        }
        self.view.bits = config.base_bits;
        self.view.kib = config.pow_kib;
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        pipe.feed.install(board);
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> Result<()> {
        if self.store.busy() {
            return Ok(());
        }
        let Some(job) = &mut self.job else {
            return Ok(());
        };
        let mut changes = job.changes();
        if let Some(pipe) = &self.pipeline {
            changes.extend(
                pipe.logging
                    .iter()
                    .map(|proof| (proof.index, Mark::Pending)),
            );
        }
        if !changes.is_empty() {
            self.store.record(changes)?;
        }
        Ok(())
    }

    pub(crate) fn cancel_publications(&mut self) {
        if let Some(pipe) = &mut self.pipeline {
            pipe.gate.stop();
            if let Some(job) = &mut self.job {
                pipe.withdraw(job);
            }
        }
    }

    pub(crate) fn drain_writes(&self) -> bool {
        self.store.busy()
            || self
                .pipeline
                .as_ref()
                .is_some_and(|pipe| !pipe.writes.is_empty() || pipe.requests.len() > pipe.verifying)
    }

    fn collect_receipts(&mut self) -> Result<()> {
        if self.pipeline.is_none() {
            return Ok(());
        }
        while let Some(done) = self
            .pipeline
            .as_mut()
            .and_then(|pipe| pipe.writes.try_join_next())
        {
            self.record_receipt(done?)?;
        }
        if matches!(
            self.view.phase,
            Phase::Stopped | Phase::Paused | Phase::Conflict | Phase::Idle
        ) {
            self.finish_pause()?;
        }
        Ok(())
    }

    fn finish_pause(&mut self) -> Result<()> {
        // Concurrent GETs may carry a longer Retry-After than the request that paused us.
        while let Some(done) = self
            .pipeline
            .as_mut()
            .and_then(|pipe| pipe.requests.try_join_next())
        {
            match done? {
                Report::Quote(index, duration, quote) => self.quote(index, duration, quote)?,
                Report::Refresh(Err(error)) => self.request_failed(&error)?,
                Report::Verified(..) => self.check_finished()?,
                Report::Refresh(Ok(_)) => {}
            }
        }
        self.flush()?;
        if !self.drain_writes() {
            if let Some(job) = self.job.take() {
                job.report(&mut self.view);
            }
            self.pipeline = None;
        }
        Ok(())
    }

    pub(crate) async fn shutdown_writes(&mut self) -> Result<()> {
        self.cancel_publications();
        self.view.phase = Phase::Stopped;
        let receipts = timeout(SHUTDOWN_GRACE, self.finish_writes()).await;
        // Only HTTP is subject to the grace period. Never abandon a SQLite
        // transaction (or unlock the state directory while one is running).
        self.flush()?;
        while let Some(done) = self.store.next().await {
            let _saved = self.store.accept(done?)?;
            self.flush()?;
        }
        receipts.unwrap_or(Ok(()))
    }

    /// cancel-safe: yes; unreceived writes keep their durable pending intent.
    async fn finish_writes(&mut self) -> Result<()> {
        while let Some(pipe) = &mut self.pipeline {
            let Some(done) = pipe.writes.join_next().await else {
                break;
            };
            self.record_receipt(done?)?;
        }
        Ok(())
    }

    fn record_receipt(&mut self, receipt: Receipt) -> Result<()> {
        match receipt {
            Receipt::Unsent(index) => self.unsent(index),
            Receipt::Sent {
                solution,
                duration,
                response,
            } => {
                self.metrics
                    .api(duration, matches!(response, Ok(Reply::Accepted)));
                if self.job.is_none() && self.view.phase != Phase::Running {
                    return self.detached_response(response);
                }
                self.receipt(solution, response)
            }
        }
    }

    fn unsent(&mut self, index: usize) -> Result<()> {
        if let Some(job) = &mut self.job {
            job.transition(index, Mark::Open);
        }
        if self.view.phase == Phase::Running {
            self.pause(Phase::Paused)?;
            self.status("Publication cancelled · resume manually");
        }
        Ok(())
    }

    fn detached_response(&mut self, response: Result<Reply>) -> Result<()> {
        // Never write a late success or rejection over the durable Pending
        // marker once the transaction history is no longer trustworthy.
        match response {
            Ok(Reply::Limited(wait)) => self.backoff("Canvas rate limit", Some(wait)),
            Ok(Reply::Closed(reason)) => self.stop_canvas(&format!("Canvas closed: {reason}")),
            Ok(Reply::Accepted | Reply::Conflict | Reply::Invalid(_) | Reply::Server(_)) => Ok(()),
            Err(error) => self.request_failed(&error),
        }
    }

    fn receipt(&mut self, solution: Solution, response: Result<Reply>) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        ensure!(
            solution.work.generation == job.generation(),
            "Obsolete publication"
        );
        let index = solution.index;
        if matches!(response, Ok(Reply::Limited(_) | Reply::Closed(_))) {
            job.transition(index, Mark::Open);
        }
        match response {
            Ok(Reply::Accepted) => self.accepted(solution),
            Ok(Reply::Conflict) => self.reprice(index, solution.work.pixel),
            Ok(Reply::Invalid(reason)) => self.invalid_request(index, &reason),
            Ok(Reply::Limited(wait)) => self.backoff("Canvas rate limit", Some(wait)),
            Ok(Reply::Closed(reason)) => self.stop_canvas(&format!("Canvas closed: {reason}")),
            Ok(Reply::Server(code)) => self.backoff(&format!("Canvas HTTP {code}"), None),
            Err(error) => self.request_failed(&error),
        }
    }

    fn accepted(&mut self, solution: Solution) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        job.transition(solution.index, Mark::Accepted);
        if pipe.feed.take_unobserved(solution.work.pixel) {
            job.observe(solution.work.pixel);
        }
        if self.view.phase == Phase::Running {
            self.retries = 0;
        }
        Ok(())
    }

    fn reprice(&mut self, index: usize, pixel: model::Pixel) -> Result<()> {
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        let _unseen = pipe.feed.take_unobserved(pixel);
        pipe.feed.invalidate();
        self.view.synced = false;
        self.job.as_mut().context("Missing job")?.conflict(index);
        self.view.conflicts = self.view.conflicts.saturating_add(1);
        Ok(())
    }

    fn invalid_request(&mut self, index: usize, reason: &str) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
        job.transition(index, Mark::Unresolved);
        self.invalid = self.invalid.saturating_add(1);
        self.view.errors = self.view.errors.saturating_add(1);
        let message = format!("Rejected: {reason}");
        if self.invalid >= 2 {
            return self.stop_canvas(&message);
        }
        self.status(message);
        Ok(())
    }

    fn stop_canvas(&mut self, message: &str) -> Result<()> {
        if self.conflict {
            self.log(message);
        } else {
            self.pause(Phase::Stopped)?;
            self.status(message);
        }
        Ok(())
    }

    fn request_failed(&mut self, error: &Error) -> Result<()> {
        if forbidden(error) {
            return self.stop_canvas(&format!("Canvas refused request: {error:#}"));
        }
        self.backoff(&error.to_string(), retry_after(error))
    }

    pub(crate) fn limit(&mut self, wait: Duration) {
        let deadline = retry_deadline(wait);
        self.limited_until = self.limited_until.max(Some(deadline));
        if let Some(pause) = &mut self.pause_until {
            *pause = (*pause).max(deadline);
        }
    }

    pub(crate) fn backoff(&mut self, reason: &str, delay: Option<Duration>) -> Result<()> {
        self.view.errors = self.view.errors.saturating_add(1);
        if let Some(wait) = delay {
            self.limit(wait);
        }
        if self.view.phase != Phase::Running && !self.recovering {
            self.log(reason);
            return Ok(());
        }
        self.pause(Phase::Paused)?;
        self.retries = self.retries.saturating_add(1);
        if self.retries > MAX_RETRIES {
            self.status(format!("{reason} · paused, resume manually"));
            return Ok(());
        }
        let wait = delay.unwrap_or_else(|| Duration::from_secs(2_u64.pow(self.retries)));
        self.pause_until = self.limited_until.max(Some(retry_deadline(wait)));
        self.status(format!("{reason} · retry in {}s", wait.as_secs().max(1)));
        Ok(())
    }

    fn complete_pass(&mut self) -> Result<()> {
        self.flush()?;
        if self.store.busy() {
            return Ok(());
        }
        if self.job.as_ref().context("Missing job")?.unresolved() > 0 {
            self.pass_finished();
            return Ok(());
        }
        self.store.start(|store| {
            store.finish()?;
            Ok(Saved::Completed)
        })
    }

    fn pass_finished(&mut self) {
        self.cancel_leases();
        if let Some(started) = self.active_since.take() {
            self.view.elapsed = started.elapsed().as_secs_f64();
        }
        if !self.conflict {
            self.view.phase = Phase::Finished;
        }
        self.view.synced = false;
        self.pending_resume = None;
        self.pause_until = None;
        self.view.resumable = self.job.as_ref().is_some_and(|job| job.unresolved() > 0);
        if self.view.resumable {
            self.status("Pass complete · retry unresolved or finish");
        } else {
            self.pipeline = None;
            self.status("Pass complete");
        }
    }
}

fn retry_deadline(wait: Duration) -> Instant {
    let now = Instant::now();
    if let Some(deadline) = now.checked_add(wait.max(Duration::from_secs(1))) {
        return deadline;
    }
    // Saturate an unrepresentable Retry-After to the last reachable whole second.
    let mut deadline = now;
    for shift in (0..u64::BITS).rev() {
        if let Some(next) = deadline.checked_add(Duration::from_secs(1_u64 << shift)) {
            deadline = next;
        }
    }
    deadline
}
