//! Bounded asynchronous work. Only this coordinator module can publish a pixel.
use crate::{observe::Call, runtime::Runtime};
use anyhow::{Context as _, Error, Result, ensure};
use canvas::{Client, Refresh, Reply, forbidden, http_status, retry_after};
use cluster::Link;
use core::{fmt::Write as _, time::Duration};
use engine::{HttpOutcome, Job, Maintenance, Operation, RequestTiming, Solution};
use feed::{Action, Feed};
use gate::{BlockFlag, Denied, Gate};
use journal::Done;
pub(crate) use journal::{Journal, Saved};
use model::{Board, Challenge, HttpStats, Phase, Queues, Snapshot as View, Stage, WaitReason};
use pressure::HttpWindow;
use recovery::Recovery;
use std::{collections::VecDeque, future::pending, mem, time::Instant};
use storage::Mark;
use supply::{MAX_READY, Supply};
use tokio::{task::JoinSet, time::timeout};

mod feed;
mod gate;
mod journal;
mod pressure;
mod recovery;
mod supply;
#[cfg(test)]
mod tests;
mod trace;

pub(crate) type WindowLimits = (usize, usize);

const PRICE_WINDOW: usize = 16;
const WRITE_WINDOW: usize = 64;
const VERIFY_WINDOW: usize = 2;
// A lease reserves verification, a running check reserves a verified slot.
// The separate intent reservation follows the current POST window.
const RETURN_LIMIT: usize = 1024;
const VERIFIED_LIMIT: usize = 448;
// Stop admitting new marks during a stalled transaction. Already admitted
// points can still retire, bounded by their respective queues.
const PROGRESS_WATERMARK: usize = 2048;
const MAX_RETRIES: u32 = 4;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

#[expect(
    clippy::partial_pub_fields,
    reason = "Manual retry reuses the client's dry board but never the previous pass's queues"
)]
pub(crate) struct Pipeline {
    feed: Feed,
    trace: Option<trace::Trace>,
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
    recovery: Recovery,
    checked: bool,
    watching: bool,
    finishing: bool,
    opened: Instant,
    window: HttpWindow,
    posts: HttpWindow,
    // The feed owns one snapshot slot, moving from configuration to RGB.
    reading: Option<Operation>,
    pricing: usize,
    verifying: usize,
}

struct Timed<Response> {
    start: Duration,
    service: Duration,
    completed: Instant,
    response: Result<Response>,
}

impl<Response> Timed<Response> {
    // For gated requests this future is first polled only after permission is granted.
    async fn measure(admitted: Instant, request: impl Future<Output = Result<Response>>) -> Self {
        let started = Instant::now();
        let response = request.await;
        let completed = Instant::now();
        Self {
            start: started.saturating_duration_since(admitted),
            service: completed.saturating_duration_since(started),
            completed,
            response,
        }
    }

    fn timing(&self) -> RequestTiming {
        RequestTiming {
            start: self.start,
            service: self.service,
            delivery: self.completed.elapsed(),
        }
    }
}

enum Report {
    Quote(usize, Option<Timed<Challenge>>),
    Verified(Solution, bool),
    Configured(Option<Timed<Refresh>>),
    Colors(Option<Timed<Board>>),
}

enum Receipt {
    Unsent(Solution, Denied),
    Sent(Solution, Timed<Reply>),
}

pub(crate) struct Ready(Completion);

enum Completion {
    Write(Receipt),
    Work(Report),
}

impl Pipeline {
    #[expect(
        clippy::too_many_lines,
        reason = "Keep each bounded queue and its initial admission state together"
    )]
    pub(crate) fn new(client: Client) -> Self {
        let ceiling = client.request_ceiling();
        Self {
            feed: Feed::new(client.listen()),
            trace: None,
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
            recovery: Recovery::default(),
            checked: false,
            watching: false,
            finishing: false,
            opened: Instant::now(),
            window: HttpWindow::new(PRICE_WINDOW, ceiling),
            posts: HttpWindow::new(WRITE_WINDOW, ceiling),
            reading: None,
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

    pub(crate) const fn finishing(&self) -> bool {
        self.finishing
    }

    pub(crate) const fn watching(&self) -> bool {
        self.watching
    }

    pub(crate) fn can_compute(&self) -> bool {
        self.feed.can_compute()
    }

    fn synchronize(&mut self, job: &mut Job) -> Action {
        let action = self.feed.poll(job);
        if !matches!(action, Action::Ready | Action::Background) {
            return action;
        }
        let confirmed = self.feed.confirm_ready(job);
        if confirmed != Action::Ready {
            return confirmed;
        }
        self.reconcile(job);
        action
    }

    fn reconcile(&mut self, job: &mut Job) {
        if self.feed.take_refreshed() {
            self.checked = true;
            job.reconcile_exhausted();
        }
        self.checked |= self.feed.take_review();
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

    fn outbox_limit(&self) -> usize {
        self.posts.limit().saturating_mul(2).clamp(256, 1024)
    }

    fn post_backlog(&self) -> bool {
        // An in-progress commit already owns the next slots. Actual HTTP
        // service time, not the commit itself, must justify growing the window.
        self.committed_slots().saturating_add(self.logging.len())
            >= self.posts.limit().saturating_mul(4).div_ceil(5)
            && (!self.outbox.is_empty() || !self.verified.is_empty())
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
            .min(
                admitted
                    .saturating_add(job.unpriced())
                    .saturating_add(self.recovery.waiting()),
            )
            .min(MAX_READY.saturating_sub(leased))
    }

    fn prefetch(&mut self, job: &mut Job, view: &View, link: Option<&Link>) {
        self.supply.observe(&view.accepted_history);
        let limit = self.window.limit();
        if self.pricing >= limit || (job.unpriced() == 0 && self.recovery.waiting() == 0) {
            return;
        }
        let target = self.ready_limit(job, view, job.leased());
        let slots = limit.min(target.saturating_sub(job.available()));
        self.fill_prices(job, slots, link);
    }

    fn fill_prices(&mut self, job: &mut Job, slots: usize, link: Option<&Link>) {
        while self.pricing < slots && job.dirty() < PROGRESS_WATERMARK {
            if self.recovery.waiting() > 0
                && self.retry_price(job, link.map(Link::block_flag), Instant::now())
            {
                continue;
            }
            if job.unpriced() == 0 {
                break;
            }
            let count = slots
                .saturating_sub(self.pricing)
                .min(PROGRESS_WATERMARK.saturating_sub(job.dirty()));
            for index in job.fetch(count) {
                self.schedule_quote(job, index, link.map(Link::block_flag));
            }
        }
    }

    fn schedule_quote(&mut self, job: &Job, index: usize, blocked: Option<BlockFlag>) {
        let Some(pixel) = job.pixel(index) else {
            return;
        };
        let client = self.client.clone();
        let gate = self.reads.clone();
        self.pricing = self.pricing.saturating_add(1);
        let admitted = Instant::now();
        let _task = self.requests.spawn(async move {
            let request = Timed::measure(admitted, client.challenge(pixel));
            Report::Quote(index, gate.start(blocked, request).await.ok())
        });
    }

    fn downstream(&self) -> WaitReason {
        if self.candidates.is_empty() {
            WaitReason::Compute
        } else if self.verified.len().saturating_add(self.verifying) < VERIFIED_LIMIT {
            WaitReason::Verify
        } else if self.publish_used() >= self.outbox_limit() {
            WaitReason::Publish
        } else {
            WaitReason::Journal
        }
    }

    fn wait_reason(&self, job: &Job, view: &View, leased: usize) -> WaitReason {
        if !view.synced {
            WaitReason::Sync
        } else if self.watching {
            WaitReason::Unknown
        } else if job.dirty() >= PROGRESS_WATERMARK {
            WaitReason::Journal
        } else if leased >= self.computing_limit()
            && (job.available() > 0 || !self.candidates.is_empty())
        {
            self.downstream()
        } else if job.available() > 0 {
            WaitReason::Scheduler
        } else if self.pricing > 0 || job.unpriced() > 0 || self.recovery.waiting() > 0 {
            WaitReason::Pricing
        } else if self.post_backlog() && self.publish_used() >= self.outbox_limit() {
            WaitReason::Publish
        } else {
            WaitReason::Tail
        }
    }

    fn queues(&self, job: &Job, view: &View) -> Queues {
        let leased = job.leased();
        let stage = |used, limit| Stage { used, limit };
        Queues {
            pricing: stage(self.pricing, self.window.limit()),
            ready: stage(job.available(), self.ready_limit(job, view, leased)),
            computing: stage(leased, self.computing_limit()),
            verify: stage(self.verify_used(), RETURN_LIMIT),
            journal: stage(
                self.journal_used(),
                VERIFIED_LIMIT.saturating_add(self.posts.limit()),
            ),
            publish: stage(self.publish_used(), self.outbox_limit()),
            reason: self.wait_reason(job, view, leased),
        }
    }

    pub(crate) fn http_slots(&self, stats: &mut HttpStats) {
        let stage = |used, limit| Stage { used, limit };
        stats.pricing.slots = stage(self.pricing, self.window.limit());
        stats.publish.slots = stage(self.writes.len(), self.posts.limit());
        stats.publish_pressure = self.posts.pressure();
        stats.config.slots = stage(usize::from(self.reading == Some(Operation::Config)), 1);
        stats.board.slots = stage(usize::from(self.reading == Some(Operation::Board)), 1);
        stats.pricing_pressure = self.window.pressure();
    }

    fn refresh(&mut self, blocked: Option<BlockFlag>) {
        let client = self.client.clone();
        let gate = self.reads.clone();
        self.reading = Some(Operation::Config);
        let admitted = Instant::now();
        let _task = self.requests.spawn(async move {
            let request = Timed::measure(admitted, client.refresh());
            Report::Configured(gate.start(blocked, request).await.ok())
        });
    }

    fn read_board(&mut self, plan: Refresh, blocked: Option<BlockFlag>) {
        let gate = self.reads.clone();
        self.reading = Some(Operation::Board);
        let admitted = Instant::now();
        let _task = self.requests.spawn(async move {
            let request = Timed::measure(admitted, plan.read());
            Report::Colors(gate.start(blocked, request).await.ok())
        });
    }

    fn submit(&mut self, solution: Solution, author: String, blocked: Option<BlockFlag>) {
        let client = self.client.clone();
        let gate = self.feed.gate().clone();
        let work = solution.work;
        self.feed.submitted(work.pixel);
        let admitted = Instant::now();
        let _task = self.writes.spawn(async move {
            let request = client.paint(work.pixel, work.challenge, solution.nonce, &author);
            match gate.start(blocked, Timed::measure(admitted, request)).await {
                Ok(reply) => Receipt::Sent(solution, reply),
                Err(reason) => Receipt::Unsent(solution, reason),
            }
        });
    }

    // These proofs are still recoverable as ordinary work after a crash.
    // A committing intent already has a reserved spot in the outbox.
    fn fill_outbox(&mut self) {
        let room = self
            .outbox_limit()
            .saturating_sub(self.publish_used())
            .saturating_sub(self.logging.len());
        let count = room.min(self.verified.len());
        self.outbox.extend(self.verified.drain(..count));
    }

    fn batch(&mut self, job: &mut Job) {
        // Pending is ambiguous after a crash: only log targets with a POST slot.
        let slots = self.posts.limit().saturating_sub(self.committed_slots());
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
        while self.writes.len() < self.posts.limit() {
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

    fn start_windows(&mut self, recovery: Option<WindowLimits>) -> &'static str {
        if let Some((price, post)) = recovery {
            self.window.restore(price);
            self.posts.restore(post);
            "HTTP/2 rotation"
        } else {
            self.window.start_live();
            self.posts.start_live();
            "manual start"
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
    pub(crate) fn start_live_http(&mut self) -> Result<()> {
        if self.view.dry_run {
            return Ok(());
        }
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        let reason = match (self.recovering, self.rotation_limits.take()) {
            (false, _) => pipe.start_windows(None),
            (true, None) => "automatic recovery",
            (true, limits) => pipe.start_windows(limits),
        };
        let price = pipe.window.limit();
        let post = pipe.posts.limit();
        self.event(format!(
            "HTTP slots · {reason} · GET price {price} · POST {post}"
        ));
        Ok(())
    }

    pub(crate) fn blocking_stage(&self) -> WaitReason {
        match (&self.job, &self.pipeline) {
            (Some(job), Some(pipe)) => pipe.wait_reason(job, &self.view, job.leased()),
            _ => WaitReason::Unknown,
        }
    }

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
            Saved::Edited(change) => self.edited(*change),
            Saved::Completed => self.pass_finished(),
            Saved::Cleared => self.cleared(),
        }
        self.tick()
    }

    fn journal_failed(&mut self, error: &Error) {
        // Detach the failed pass before cancellation can stage any more marks.
        // Keep only the pipeline until outstanding HTTP limits have been read.
        if let Some(job) = self.job.take() {
            job.report(&mut self.view);
        }
        self.edit = None;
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
        if self.view.phase != Phase::Running
            || self.pipeline.as_ref().is_some_and(Pipeline::finishing)
        {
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
        if let Some(edit) = self.edit.take() {
            return self.commit_edit(edit);
        }
        self.resume_due()
    }

    fn resume_due(&mut self) -> Result<()> {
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
        let action = self.update_feed()?;
        if !self.view.synced {
            pressure::suspend(self);
        }
        self.trace_sync(action);
        self.handle_sync(action)
    }

    fn update_feed(&mut self) -> Result<Action> {
        let job = self.job.as_mut().context("Missing job")?;
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        let action = pipe.synchronize(job);
        let synced = matches!(action, Action::Ready | Action::Background);
        if synced && !self.view.synced {
            self.metrics
                .begin_coverage(job.generation(), job.on_board());
        }
        self.view.synced = synced;
        self.view.deferred = job.deferred().saturating_add(pipe.feed.unknown());
        pipe.feed
            .sync_detail()
            .clone_into(&mut self.view.sync_detail);
        Ok(action)
    }

    fn handle_sync(&mut self, action: Action) -> Result<()> {
        match action {
            Action::Disconnected => {
                self.view.reconnects = self.view.reconnects.saturating_add(1);
                self.backoff("Canvas stream disconnected", None)?;
                self.next_sync = Some("barrier · WS reconnect");
            }
            Action::Forbidden => self.stop_canvas("Canvas WebSocket forbidden (HTTP 403)")?,
            Action::Limited(wait) => self.backoff("Canvas WebSocket rate limit", Some(wait))?,
            Action::Refresh | Action::Background => {
                self.view.refreshes = self.view.refreshes.saturating_add(1);
                self.pipeline
                    .as_mut()
                    .context("Missing pipeline")?
                    .refresh(self.link.as_ref().map(Link::block_flag));
            }
            Action::Wait | Action::Ready => {}
        }
        Ok(())
    }

    fn advance_available(&mut self) -> Result<()> {
        if self.view.synced {
            return self.advance();
        }
        // A pending stream control prevents new publications until inspected.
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
        let pipe = self
            .pipeline
            .as_mut()
            .context("Missing Canvas connection")?;
        let state = job.maintain(Instant::now(), mem::take(&mut pipe.checked));
        pipe.watching = matches!(state, Maintenance::Watch);
        match state {
            Maintenance::Done if self.view.adding => return Ok(()),
            Maintenance::Done => return self.complete_pass(),
            Maintenance::Watch => {
                if pipe.opened.elapsed() >= Duration::from_secs(30) {
                    self.retries = 0;
                }
                return Ok(());
            }
            Maintenance::Check => pipe.feed.review(),
            Maintenance::Working => {}
        }
        self.pump()
    }

    fn pump(&mut self) -> Result<()> {
        let job = self.job.as_mut().context("Missing job")?;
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
        pipe.prefetch(job, &self.view, self.link.as_ref());
        self.distribute();
        pressure::observe(self);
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
            Report::Quote(index, quote) => return self.quote(index, quote),
            Report::Verified(..) if self.view.phase != Phase::Running => {
                return self.check_finished();
            }
            Report::Verified(solution, true) => return self.verified(solution),
            Report::Verified(solution, false) => return self.reject_proof(solution),
            Report::Configured(config) => {
                if let Some(plan) = self.snapshot_result(Operation::Config, config)? {
                    self.request_board(plan)?;
                }
            }
            Report::Colors(colors) => {
                if let Some(board) = self.snapshot_result(Operation::Board, colors)? {
                    let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
                    pipe.feed.install(board);
                }
            }
        }
        Ok(())
    }

    fn snapshot_result<Response>(
        &mut self,
        operation: Operation,
        read: Option<Timed<Response>>,
    ) -> Result<Option<Response>> {
        self.pipeline.as_mut().context("Missing pipeline")?.reading = None;
        let Some(call) = read else {
            return Ok(None);
        };
        self.record_http(operation, &call, read_outcome(&call.response));
        match call.response {
            Ok(payload) if self.view.phase == Phase::Running => Ok(Some(payload)),
            Ok(_) => Ok(None),
            Err(error) => {
                self.request_failed(operation, &error)?;
                Ok(None)
            }
        }
    }

    fn quote(&mut self, index: usize, read: Option<Timed<Challenge>>) -> Result<()> {
        let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
        pipe.pricing = pipe.pricing.saturating_sub(1);
        let Some(call) = read else {
            return Ok(());
        };
        let outcome = read_outcome(&call.response);
        pipe.window.completed(call.completed, call.service, outcome);
        self.record_http(Operation::Pricing, &call, outcome);
        match call.response {
            Ok(price) => self.offer_price(index, price),
            Err(error) => self.transient(Operation::Pricing, index, &error),
        }
    }

    fn offer_price(&mut self, index: usize, price: Challenge) -> Result<()> {
        count_quote(&mut self.view, price.bits);
        if self.view.phase == Phase::Running {
            self.metrics.quote(price);
            let pipe = self.pipeline.as_mut().context("Missing pipeline")?;
            self.view.kib = price.kib;
            pipe.recovery.priced(index);
            pipe.supply.quoted(price);
            self.job
                .as_mut()
                .context("Missing job")?
                .offer(index, price);
        }
        Ok(())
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
        if !pipe.feed.discard_config() {
            pipe.read_board(plan, self.link.as_ref().map(Link::block_flag));
        }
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
        let repairs = job.repair_updates();
        if !changes.is_empty() || !repairs.is_empty() {
            self.store.record(changes, repairs)?;
        }
        Ok(())
    }

    pub(crate) fn cancel_publications(&mut self) {
        self.end_sync("cancelled");
        if let Some(pipe) = &mut self.pipeline {
            pipe.feed.gate().stop();
            pipe.reads.stop();
            pipe.client.stop_diagnostics();
            if let Some(job) = &mut self.job {
                pipe.withdraw(job);
            }
        }
    }

    pub(crate) fn drain_writes(&self) -> bool {
        !self.pending.is_empty()
            || self.store.busy()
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
        while let Some(done) = self
            .pipeline
            .as_mut()
            .and_then(|pipe| pipe.requests.try_join_next())
        {
            // Concurrent GETs can extend Retry-After; discard only their successful payloads.
            self.handle_report(done?)?;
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

    fn record_http<Response>(
        &mut self,
        operation: Operation,
        call: &Timed<Response>,
        outcome: HttpOutcome,
    ) {
        let timing = call.timing();
        self.metrics.api(operation, timing, outcome);
        if let Some(pipe) = &self.pipeline {
            pipe.client.observe_protocol(&mut self.view.transport);
        }
        let failure = if outcome == HttpOutcome::Failed {
            call.response.as_ref().err().map(canvas::failure_kind)
        } else {
            None
        };
        if let Some(recorder) = &self.recorder
            && !self.view.dry_run
        {
            let sample = Call::new(operation, timing, outcome, failure);
            recorder.push(self.current_generation(), sample);
        }
        if outcome != HttpOutcome::Success {
            self.http_problem(operation, outcome, failure);
        }
    }

    fn current_generation(&self) -> u64 {
        self.job
            .as_ref()
            .map_or(self.view.generation, Job::generation)
    }

    fn http_problem(&mut self, operation: Operation, outcome: HttpOutcome, failure: Option<&str>) {
        if let Some(cause) = failure {
            count_failure(&mut self.view.transport, operation, cause);
        }
        let label = operation_label(operation);
        let problem = &mut self.view.http.last_problem;
        problem.clear();
        if let HttpOutcome::Status(code) = outcome {
            let _ = write!(problem, "{label} HTTP {code}");
        } else {
            let _ = write!(problem, "{label} failed");
        }
    }

    fn record_receipt(&mut self, receipt: Receipt) -> Result<()> {
        let (solution, call) = match receipt {
            Receipt::Unsent(solution, reason) => return self.unsent(solution, reason),
            Receipt::Sent(solution, call) => (solution, call),
        };
        self.record_publication(&call);
        if self.job.is_none() && self.view.phase != Phase::Running {
            if matches!(call.response, Ok(Reply::Accepted))
                && let Some(paints) = &mut self.view.pass_paints
            {
                paints.record(solution.lane);
            }
            return self.detached_response(call.response);
        }
        self.receipt(solution, call.response)
    }

    fn record_publication(&mut self, call: &Timed<Reply>) {
        let outcome = post_outcome(&call.response);
        self.record_http(Operation::Publish, call, outcome);
        if let Some(pipe) = &mut self.pipeline {
            pipe.posts.completed(call.completed, call.service, outcome);
            // Only an explicit downstream refusal constrains the other lane.
            if let HttpOutcome::Status(code) = outcome
                && code != 409
            {
                pipe.window.downstream_refused(code);
            }
        }
        if let Ok(Reply::Conflict(conflict)) = &call.response {
            record_conflict(&mut self.view.http, conflict);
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
            Ok(Reply::Limited(wait)) => self.backoff("POST HTTP 429 · rate limit", Some(wait)),
            Ok(Reply::Closed(_)) => self.stop_canvas("POST HTTP 403 · forbidden"),
            Ok(Reply::Accepted | Reply::Conflict(_) | Reply::Invalid(_) | Reply::Server(_)) => {
                Ok(())
            }
            Err(error) => self.request_failed(Operation::Publish, &error),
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
            Ok(Reply::Conflict(_)) => self.reprice(index, solution.work.pixel),
            Ok(Reply::Invalid(_)) => self.invalid_request(index, solution.work.pixel),
            Ok(Reply::Limited(wait)) => self.backoff("POST HTTP 429 · rate limit", Some(wait)),
            Ok(Reply::Closed(_)) => self.stop_canvas("POST HTTP 403 · forbidden"),
            Ok(Reply::Server(code)) => self.backoff(&format!("POST HTTP {code}"), None),
            Err(error) => self.transient(Operation::Publish, index, &error),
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
        let before = job.deferred();
        job.conflict(index);
        if job.deferred() > before {
            pipe.feed.conflict(index);
        }
        self.view.conflicts = self.view.conflicts.saturating_add(1);
        Ok(())
    }

    fn invalid_request(&mut self, index: usize, pixel: model::Pixel) -> Result<()> {
        if let Some(pipe) = &mut self.pipeline {
            let _ = pipe.feed.take_unobserved(pixel);
        }
        let job = self.job.as_mut().context("Missing job")?;
        job.transition(index, Mark::Unresolved);
        self.invalid = self.invalid.saturating_add(1);
        self.view.errors = self.view.errors.saturating_add(1);
        let message = "POST HTTP 400 · invalid request";
        if self.invalid >= 2 {
            return self.stop_canvas(message);
        }
        self.status(message);
        Ok(())
    }

    pub(crate) fn stop_canvas(&mut self, message: &str) -> Result<()> {
        if self.conflict {
            self.log(message);
        } else {
            self.pause(Phase::Stopped)?;
            self.status(message);
        }
        Ok(())
    }

    fn request_failed(&mut self, operation: Operation, error: &Error) -> Result<()> {
        let label = operation_label(operation);
        let message = if let Some(code) = http_status(error) {
            format!("{label} HTTP {code}")
        } else if let Some(reason) = canvas::transport_failure(error) {
            let detail = format!("{label} · {reason}");
            self.view.http.last_problem.clone_from(&detail);
            detail
        } else {
            format!("{label} failed")
        };
        if matches!(operation, Operation::Config | Operation::Board) {
            self.end_sync(&message);
            if self.retry_background_read(error) {
                return Ok(());
            }
        }
        self.retry_failure(&message, error)
    }

    fn retry_failure(&mut self, message: &str, error: &Error) -> Result<()> {
        if forbidden(error) {
            return self.stop_canvas(message);
        }
        if canvas::orderly_shutdown(error) && self.view.phase == Phase::Running {
            return self.rotate_connection(message);
        }
        self.backoff(message, retry_after(error))
    }

    fn retry_background_read(&mut self, error: &Error) -> bool {
        if self.view.phase == Phase::Running
            && let Some(reason) = canvas::transport_failure(error)
            && reason != "protocol negotiation"
            && let Some(pipe) = &mut self.pipeline
            && let Some(delay) = pipe.feed.retry_background()
        {
            self.view.errors = self.view.errors.saturating_add(1);
            self.event(format!(
                "Background sync · retry in {}s · WS live",
                delay.as_secs()
            ));
            return true;
        }
        false
    }

    pub(crate) fn limit(&mut self, wait: Duration) {
        self.rotation_limits = None;
        let deadline = retry_deadline(wait);
        self.limited_until = self.limited_until.max(Some(deadline));
        if let Some(pause) = &mut self.pause_until {
            *pause = (*pause).max(deadline);
        }
    }

    pub(crate) fn backoff(&mut self, reason: &str, delay: Option<Duration>) -> Result<()> {
        self.rotation_limits = None;
        self.view.errors = self.view.errors.saturating_add(1);
        if let Some(wait) = delay {
            self.limit(wait);
        }
        if self.view.phase != Phase::Running && !self.recovering {
            self.log(reason);
            return Ok(());
        }
        self.pause(Phase::Paused)?;
        self.next_sync = Some("barrier · HTTP recovery");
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
                .is_some_and(|pipe| pipe.feed.background_pending())
        {
            return Ok(());
        }
        if self.job.as_ref().context("Missing job")?.unresolved() > 0 {
            self.pass_finished();
            return Ok(());
        }
        if let Some(pipe) = &mut self.pipeline {
            pipe.finishing = true;
        }
        self.store
            .start(|store| store.finish().map(|()| Saved::Completed))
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

fn count_failure(transport: &mut model::TransportStats, operation: Operation, cause: &str) {
    let channel = match operation {
        Operation::Pricing => &mut transport.pricing,
        Operation::Publish => &mut transport.publish,
        Operation::Board => &mut transport.board,
        Operation::Config => &mut transport.config,
    };
    if let Some(count) = channel.failures.get_mut(cause) {
        *count = count.saturating_add(1);
    } else {
        let _previous = channel.failures.insert(cause.to_owned(), 1);
    }
}

const fn count_quote(view: &mut View, bits: u8) {
    let count = if bits == view.bits {
        &mut view.http.base_quotes
    } else {
        &mut view.http.other_quotes
    };
    *count = count.saturating_add(1);
}

const fn operation_label(operation: Operation) -> &'static str {
    match operation {
        Operation::Pricing => "Price",
        Operation::Publish => "POST",
        Operation::Config => "Config",
        Operation::Board => "RGB",
    }
}

fn read_outcome<Response>(response: &Result<Response>) -> HttpOutcome {
    match response {
        Ok(_) => HttpOutcome::Success,
        Err(error) => http_status(error).map_or(HttpOutcome::Failed, HttpOutcome::Status),
    }
}

fn post_outcome(response: &Result<Reply>) -> HttpOutcome {
    match response {
        Ok(Reply::Accepted) => HttpOutcome::Success,
        Ok(Reply::Invalid(_)) => HttpOutcome::Status(400),
        Ok(Reply::Closed(_)) => HttpOutcome::Status(403),
        Ok(Reply::Conflict(_)) => HttpOutcome::Status(409),
        Ok(Reply::Limited(_)) => HttpOutcome::Status(429),
        Ok(Reply::Server(code)) => HttpOutcome::Status(*code),
        Err(error) => http_status(error).map_or(HttpOutcome::Failed, HttpOutcome::Status),
    }
}

fn record_conflict(stats: &mut HttpStats, conflict: &canvas::Conflict) {
    stats.conflict_bits = conflict.bits;
    if let Some(reason) = conflict.reason.as_deref() {
        stats.last_problem.push_str(conflict_category(reason));
    }
}

// A server can echo coordinates, author or proof in a reason. Only publish known categories.
fn conflict_category(reason: &str) -> &'static str {
    for word in reason.split(|letter: char| !letter.is_ascii_alphabetic()) {
        if word.eq_ignore_ascii_case("duplicate") || word.eq_ignore_ascii_case("spent") {
            return " · duplicate";
        }
        if word.eq_ignore_ascii_case("stale") || word.eq_ignore_ascii_case("expired") {
            return " · stale";
        }
        if word.eq_ignore_ascii_case("price") || word.eq_ignore_ascii_case("bits") {
            return " · price";
        }
    }
    " · conflict"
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
