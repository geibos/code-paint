//! Bounded asynchronous work. Only this coordinator module can publish a pixel.
use crate::runtime::Runtime;
use anyhow::{Context as _, Error, Result, ensure};
use canvas::{Client, Refresh, Reply, forbidden, retry_after};
use cluster::Link;
use core::time::Duration;
use engine::{Job, Solution};
use feed::{Action, Feed};
use gate::{BlockFlag, Denied, Gate};
use journal::Done;
pub(crate) use journal::{Journal, Saved};
use model::{Board, Challenge, Phase, Queues, Snapshot as View, Stage, WaitReason};
use std::{collections::VecDeque, future::pending, time::Instant};
use storage::Mark;
use supply::{MAX_READY, Supply};
use tokio::{task::JoinSet, time::timeout};

mod feed;
mod gate;
mod journal;
mod supply;
#[cfg(test)]
mod tests;

const PRICE_WINDOW: usize = 16;
const WRITE_WINDOW: usize = 64;
const VERIFY_WINDOW: usize = 2;
// A lease reserves verification, a running check reserves a verified slot.
// Keep one HTTP window of journal slots separate for committing intents.
const RETURN_LIMIT: usize = 1024;
const JOURNAL_LIMIT: usize = 512;
const VERIFIED_LIMIT: usize = JOURNAL_LIMIT - WRITE_WINDOW;
const OUTBOX_LIMIT: usize = 256;
// Stop admitting new marks during a stalled transaction. Already admitted
// points can still retire, bounded by their respective queues.
const PROGRESS_WATERMARK: usize = 2048;
const CONFLICT_WINDOW: Duration = Duration::from_secs(1);
const MAX_RETRIES: u32 = 4;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

#[expect(
    clippy::partial_pub_fields,
    reason = "Manual retry reuses the client's dry board but never the previous pass's queues"
)]
pub(crate) struct Pipeline {
    feed: Feed,
    reads: Gate,
    pub client: Client,
    requests: JoinSet<Report>,
    writes: JoinSet<Receipt>,
    candidates: VecDeque<Solution>,
    verified: VecDeque<Solution>,
    outbox: VecDeque<Solution>,
    logging: Vec<Solution>,
    approved: VecDeque<Solution>,
    supply: Supply,
    conflict_since: Option<Instant>,
    pricing: usize,
    verifying: usize,
}

enum Report {
    Quote(usize, Duration, Result<Challenge>),
    Verified(Solution, bool),
    Configured(Result<Refresh>),
    Colors(Result<Board>),
    Cancelled,
}

enum Receipt {
    Unsent(Solution, Denied),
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
            reads: Gate::default(),
            client,
            requests: JoinSet::new(),
            writes: JoinSet::new(),
            candidates: VecDeque::new(),
            verified: VecDeque::new(),
            outbox: VecDeque::new(),
            logging: Vec::new(),
            approved: VecDeque::new(),
            supply: Supply::default(),
            conflict_since: None,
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

    pub(crate) fn can_compute(&self) -> bool {
        self.feed.can_compute()
    }

    fn synchronize(&mut self, job: &mut Job) -> Action {
        if job.only_deferred()
            || self
                .conflict_since
                .is_some_and(|start| start.elapsed() >= CONFLICT_WINDOW)
        {
            self.feed.request_refresh();
        }
        let action = self.feed.poll(job);
        if !matches!(action, Action::Ready | Action::Background) {
            return action;
        }
        let confirmed = self.feed.confirm_ready();
        if confirmed != Action::Ready {
            return confirmed;
        }
        if self.feed.take_refreshed() {
            job.release_deferred();
            self.conflict_since = None;
        }
        action
    }

    pub(crate) fn verify(&mut self, candidate: Solution) {
        self.candidates.push_back(candidate);
    }

    fn verify_used(&self) -> usize {
        self.candidates.len().saturating_add(self.verifying)
    }

    fn journal_used(&self) -> usize {
        self.verified.len().saturating_add(self.logging.len())
    }

    fn committed_slots(&self) -> usize {
        self.approved.len().saturating_add(self.writes.len())
    }

    fn publish_used(&self) -> usize {
        self.outbox.len().saturating_add(self.committed_slots())
    }

    fn computing_limit(&self) -> usize {
        RETURN_LIMIT.saturating_sub(self.verify_used())
    }

    pub(crate) fn dispatch_room(&self, job: &Job) -> usize {
        self.computing_limit()
            .saturating_sub(job.leased())
            .min(PROGRESS_WATERMARK.saturating_sub(job.dirty()))
            .min(job.available())
    }

    fn check_proofs(&mut self) {
        // A proof can cost up to 64 MiB. Also reserve journal room before starting it.
        let slots = VERIFY_WINDOW.min(VERIFIED_LIMIT.saturating_sub(self.verified.len()));
        for _ in self.verifying..slots {
            let Some(candidate) = self.candidates.pop_front() else {
                break;
            };
            self.verifying = self.verifying.saturating_add(1);
            let _task = self.requests.spawn_blocking(move || {
                Report::Verified(candidate, compute::verify(&candidate.work, candidate.nonce))
            });
        }
    }

    fn ready_limit(&self, job: &Job, view: &View, leased: usize) -> usize {
        let admitted = job.available().saturating_add(self.pricing);
        // Never discard quotes when demand falls. Every lease can return to
        // ready on expiry or an empty slice, even after another round of GETs.
        self.supply
            .target(view)
            .min(admitted.saturating_add(job.unpriced()))
            .min(MAX_READY.saturating_sub(leased))
    }

    fn prefetch(&mut self, job: &mut Job, view: &View) {
        self.supply.observe(&view.accepted_history);
        if self.pricing == PRICE_WINDOW || job.unpriced() == 0 {
            return;
        }
        let target = self.ready_limit(job, view, job.leased());
        let slots = PRICE_WINDOW.min(target.saturating_sub(job.available()));
        while self.pricing < slots && job.unpriced() != 0 && job.dirty() < PROGRESS_WATERMARK {
            let count = slots
                .saturating_sub(self.pricing)
                .min(PROGRESS_WATERMARK.saturating_sub(job.dirty()));
            for index in job.fetch(count) {
                self.schedule_quote(job, index);
            }
        }
    }

    fn schedule_quote(&mut self, job: &Job, index: usize) {
        let Some(pixel) = job.pixel(index) else {
            return;
        };
        let client = self.client.clone();
        self.pricing = self.pricing.saturating_add(1);
        let _task = self.requests.spawn(async move {
            let started = Instant::now();
            let quote = client.challenge(pixel).await;
            Report::Quote(index, started.elapsed(), quote)
        });
    }

    fn downstream(&self) -> WaitReason {
        if self.candidates.is_empty() {
            WaitReason::Compute
        } else if self.verified.len().saturating_add(self.verifying) < VERIFIED_LIMIT {
            WaitReason::Verify
        } else if self.publish_used() == OUTBOX_LIMIT {
            WaitReason::Publish
        } else {
            WaitReason::Journal
        }
    }

    fn wait_reason(&self, job: &Job, view: &View, leased: usize) -> WaitReason {
        if !view.synced {
            WaitReason::Sync
        } else if job.dirty() >= PROGRESS_WATERMARK {
            WaitReason::Journal
        } else if leased >= self.computing_limit()
            && (job.available() > 0 || !self.candidates.is_empty())
        {
            self.downstream()
        } else if job.available() > 0 {
            WaitReason::Scheduler
        } else if self.pricing > 0 || job.unpriced() > 0 {
            WaitReason::Pricing
        } else {
            WaitReason::Tail
        }
    }

    fn queues(&self, job: &Job, view: &View) -> Queues {
        let leased = job.leased();
        let stage = |used, limit| Stage { used, limit };
        Queues {
            pricing: stage(self.pricing, PRICE_WINDOW),
            ready: stage(job.available(), self.ready_limit(job, view, leased)),
            computing: stage(leased, self.computing_limit()),
            verify: stage(self.verify_used(), RETURN_LIMIT),
            journal: stage(self.journal_used(), JOURNAL_LIMIT),
            publish: stage(self.publish_used(), OUTBOX_LIMIT),
            reason: self.wait_reason(job, view, leased),
        }
    }

    fn refresh(&mut self) {
        let client = self.client.clone();
        let _task = self
            .requests
            .spawn(async move { Report::Configured(client.refresh().await) });
    }

    fn read_board(&mut self, plan: Refresh, blocked: Option<BlockFlag>) {
        let gate = self.reads.clone();
        let _task = self.requests.spawn(async move {
            gate.start(blocked, plan.read())
                .await
                .map_or(Report::Cancelled, Report::Colors)
        });
    }

    fn submit(&mut self, solution: Solution, author: String, blocked: Option<BlockFlag>) {
        let client = self.client.clone();
        let gate = self.feed.gate().clone();
        let work = solution.work;
        self.feed.submitted(work.pixel);
        let _task = self.writes.spawn(async move {
            let started = Instant::now();
            let request = client.paint(work.pixel, work.challenge, solution.nonce, &author);
            let response = match gate.start(blocked, request).await {
                Ok(reply) => reply,
                Err(reason) => return Receipt::Unsent(solution, reason),
            };
            Receipt::Sent {
                solution,
                duration: started.elapsed(),
                response,
            }
        });
    }

    // These proofs are still recoverable as ordinary work after a crash.
    // A committing intent already has a reserved spot in the outbox.
    fn fill_outbox(&mut self) {
        let room = OUTBOX_LIMIT
            .saturating_sub(self.publish_used())
            .saturating_sub(self.logging.len());
        let count = room.min(self.verified.len());
        self.outbox.extend(self.verified.drain(..count));
    }

    fn batch(&mut self, job: &mut Job) {
        // Pending is ambiguous after a crash: only log targets with a POST slot.
        let slots = WRITE_WINDOW.saturating_sub(self.committed_slots());
        while self.logging.len() < slots {
            let Some(solution) = self.outbox.pop_front() else {
                break;
            };
            if solution.work.generation == job.generation() && !job.skip_matching(solution.index) {
                self.logging.push(solution);
            }
        }
    }

    fn approve(&mut self) {
        self.approved.extend(self.logging.drain(..));
    }

    fn publish(&mut self, job: &mut Job, link: Option<&Link>) {
        // A refresh or a WS edit could have arrived during the commit.
        while self.writes.len() < WRITE_WINDOW {
            let Some(solution) = self.approved.pop_front() else {
                break;
            };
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
    pub(crate) fn queue_snapshot(&self) -> Queues {
        if self.view.coordinator
            && self.view.phase == Phase::Running
            && let (Some(job), Some(pipe)) = (&self.job, &self.pipeline)
        {
            return pipe.queues(job, &self.view);
        }
        Queues::default()
    }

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
        if self.view.phase == Phase::Running && !self.blocked() {
            self.advance_available()?;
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
        let action = pipe.synchronize(job);
        self.view.synced = matches!(action, Action::Ready | Action::Background);
        self.view.deferred = job.deferred();
        pipe.feed
            .sync_detail()
            .clone_into(&mut self.view.sync_detail);
        self.handle_sync(action)
    }

    fn handle_sync(&mut self, action: Action) -> Result<()> {
        match action {
            Action::Disconnected => {
                self.view.reconnects = self.view.reconnects.saturating_add(1);
                self.backoff("Canvas stream disconnected", None)?;
            }
            Action::Forbidden => self.stop_canvas("Canvas WebSocket forbidden (HTTP 403)")?,
            Action::Limited(wait) => self.backoff("Canvas WebSocket rate limit", Some(wait))?,
            Action::Refresh | Action::Background => {
                self.view.refreshes = self.view.refreshes.saturating_add(1);
                self.pipeline
                    .as_mut()
                    .context("Missing pipeline")?
                    .refresh();
            }
            Action::Wait | Action::Ready => {}
        }
        Ok(())
    }

    fn advance_available(&mut self) -> Result<()> {
        if self.view.synced {
            return self.advance();
        }
        // A soft read pauses new prices, intents and publications. The bounded
        // verify queue can still absorb the cost of previously priced work.
        if let Some(pipe) = &mut self.pipeline
            && pipe.can_compute()
        {
            pipe.fill_outbox();
            pipe.check_proofs();
            self.distribute();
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
        pipe.fill_outbox();
        if !self.store.busy() {
            pipe.batch(job);
        }
        pipe.check_proofs();
        pipe.prefetch(job, &self.view);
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
            Report::Configured(Ok(plan)) => self.request_board(plan),
            Report::Colors(Ok(board)) => {
                let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
                pipe.feed.install(board);
                Ok(())
            }
            Report::Configured(Err(error)) | Report::Colors(Err(error)) => {
                self.request_failed(&error)
            }
            Report::Cancelled => Ok(()),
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
                pipe.supply.quoted(price);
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

    fn request_board(&mut self, plan: Refresh) -> Result<()> {
        if self.view.phase != Phase::Running || self.blocked() {
            return Ok(());
        }
        let config = plan.config();
        let job = self.job.as_ref().context("Missing job")?;
        if config.read_only
            || config.ends_at != job.saved().ends_at
            || plan.size() != job.saved().board_size
        {
            return self.stop_canvas("Canvas closed or changed · review placement");
        }
        self.view.bits = config.base_bits;
        self.view.kib = config.pow_kib;
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        pipe.read_board(plan, self.link.as_ref().map(Link::block_flag));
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
            pipe.feed.gate().stop();
            pipe.reads.stop();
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

    fn retire_report(&mut self, report: Report) -> Result<()> {
        // Concurrent GETs may carry a longer Retry-After than the request that paused us.
        match report {
            Report::Quote(index, duration, quote) => self.quote(index, duration, quote),
            Report::Configured(Err(error)) | Report::Colors(Err(error)) => {
                self.request_failed(&error)
            }
            Report::Verified(..) => self.check_finished(),
            Report::Configured(Ok(_)) | Report::Colors(Ok(_)) | Report::Cancelled => Ok(()),
        }
    }

    fn finish_pause(&mut self) -> Result<()> {
        while let Some(done) = self
            .pipeline
            .as_mut()
            .and_then(|pipe| pipe.requests.try_join_next())
        {
            self.retire_report(done?)?;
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
            Receipt::Unsent(solution, reason) => self.unsent(solution, reason),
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

    fn unsent(&mut self, solution: Solution, reason: Denied) -> Result<()> {
        if let (Some(job), Some(pipe)) = (&mut self.job, &mut self.pipeline) {
            let _unseen = pipe.feed.take_unobserved(solution.work.pixel);
            if reason == Denied::Resync && self.view.phase == Phase::Running {
                // Keep the durable permit, but let the refresh proceed: this POST
                // never started and cannot race the next snapshot.
                job.defer_intent(solution.index);
                pipe.approved.push_back(solution);
                return Ok(());
            }
            job.transition(solution.index, Mark::Open);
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
        pipe.feed.accepted(job, solution.work.pixel);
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
        let job = self.job.as_mut().context("Missing job")?;
        job.conflict(index);
        if job.deferred() > 0 {
            let _ = pipe.conflict_since.get_or_insert_with(Instant::now);
        }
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
        // A background read can still carry a refusal or reconcile an exhausted point.
        if self.drain_writes()
            || self
                .pipeline
                .as_ref()
                .is_some_and(|pipe| pipe.feed.background_active())
        {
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
