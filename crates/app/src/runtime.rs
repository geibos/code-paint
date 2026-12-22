use self::dips::Dips;
use self::throughput::Throughput;
use self::waits::Waits;
use crate::{
    Options,
    control::{describe, destination},
    executor::{Completion, Executor},
    network::{Flights, MAX_BATCH},
    observe::Recorder,
    paint::{Journal, Pipeline, WindowLimits},
    power::{self, Inhibitor},
    prepare::{Edit, Prepared},
};
use anyhow::{Context as _, Result, ensure};
use cluster::{Event, Link};
use engine::{Job, Metrics};
use model::{Action, Node, Phase, Profile, Queues, Snapshot, WaitReason};
use std::future::pending;
use std::{
    net::Ipv4Addr,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use storage::{Mark, Store};

#[cfg(test)]
mod collection_tests;
#[cfg(test)]
#[path = "scenario.rs"]
mod scenario;
#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
use tokio::{
    signal,
    sync::{mpsc, watch},
    task::JoinSet,
    time::{self, MissedTickBehavior},
};

mod dips;
mod throughput;
mod waits;

type PreviewOrigin = (Phase, bool);
type Session = (Ipv4Addr, Option<Link>, Snapshot);

pub(crate) struct Runtime {
    pub options: Options,
    pub store: Journal,
    pub view: Snapshot,
    pub local_node: Node,
    pub interface: Ipv4Addr,
    pub link: Option<Link>,
    pub deadlines: Flights,
    pub executor: Executor,
    pub metrics: Metrics,
    pub recorder: Option<Arc<Recorder>>,
    pub meter: Throughput,
    pub waits: Waits,
    pub dips: Dips,
    pub power: Inhibitor,
    pub conflict: bool,
    pub pending: JoinSet<Result<Prepared>>,
    pub prepared: Option<Prepared>,
    pub preview_origin: Option<PreviewOrigin>,
    pub pipeline: Option<Pipeline>,
    pub job: Option<Job>,
    pub active_since: Option<Instant>,
    pub pause_until: Option<Instant>,
    pub limited_until: Option<Instant>,
    pub recovering: bool,
    pub recovered_generation: Option<u64>,
    pub next_sync: Option<&'static str>,
    pub rotation_limits: Option<WindowLimits>,
    pub pending_resume: Option<Phase>,
    pub edit: Option<Edit>,
    pub next_node: usize,
    pub retries: u32,
    pub invalid: u8,
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Coordinator behavior is grouped by domain across sibling modules"
)]
impl Runtime {
    pub(crate) async fn new(
        options: Options,
        store: Store,
        local_node: Node,
        interface: Ipv4Addr,
    ) -> Result<Self> {
        let coordinator = options.coordinator || options.dry_run;
        let link = cluster::start(local_node.clone(), coordinator, Some(interface)).await?;
        let view = initial_view(&options, &store, &local_node)?;
        let cached = store.get("profile")?;
        let mut app = Self::build(options, store, local_node, (interface, Some(link), view))?;
        app.log(format!(
            "LAN v{} · discovery on {interface} · trusted LAN only",
            cluster::VERSION
        ));
        app.calibrate(cached)?;
        Ok(app)
    }

    #[cfg(test)]
    pub(crate) fn isolated(store: Store) -> Result<Self> {
        use clap::Parser as _;
        let options =
            Options::try_parse_from(["code-paint", "--dry-run", "--no-gpu", "--threads", "1"])?;
        let node = options.node(&store)?;
        let view = initial_view(&options, &store, &node)?;
        Self::build(options, store, node, (Ipv4Addr::LOCALHOST, None, view))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Aggregates the fields of the coordinator without hiding initialization in defaults"
    )]
    fn build(options: Options, store: Store, local_node: Node, connected: Session) -> Result<Self> {
        let (interface, link, view) = connected;
        Ok(Self {
            options,
            store: Journal::new(store)?,
            view,
            local_node,
            interface,
            link,
            deadlines: Flights::default(),
            executor: Executor::new()?,
            metrics: Metrics::new()?,
            recorder: None,
            meter: Throughput::new(Instant::now()),
            waits: Waits::default(),
            dips: Dips::default(),
            power: Inhibitor::default(),
            conflict: false,
            pending: JoinSet::new(),
            prepared: None,
            preview_origin: None,
            pipeline: None,
            job: None,
            active_since: None,
            pause_until: None,
            limited_until: None,
            recovering: false,
            recovered_generation: None,
            next_sync: None,
            rotation_limits: None,
            pending_resume: None,
            edit: None,
            next_node: 0,
            retries: 0,
            invalid: 0,
        })
    }
}

fn saved_author(options: &Options, store: &Store) -> Result<String> {
    if let Some(chosen) = &options.name {
        store.set("author", chosen)?;
        return Ok(chosen.clone());
    }
    Ok(store.get("author")?.unwrap_or_default())
}

fn initial_view(options: &Options, store: &Store, local_node: &Node) -> Result<Snapshot> {
    let coordinator = options.coordinator || options.dry_run;
    let mut view = Snapshot {
        coordinator,
        name: local_node.name.clone(),
        author: saved_author(options, store)?,
        endpoint: initial_endpoint(options)?,
        transport: model::TransportStats {
            requested: options.http_version,
            ..model::TransportStats::default()
        },
        dry_only: options.dry_run,
        dry_run: options.dry_run,
        yes: options.yes,
        nodes: vec![local_node.clone()],
        ..Snapshot::default()
    };
    if coordinator {
        load_progress(store, &mut view)?;
    }
    Ok(view)
}

fn load_progress(store: &Store, view: &mut Snapshot) -> Result<()> {
    let Some((saved, marks)) = store.load()? else {
        return Ok(());
    };
    view.job = describe(&saved)?;
    view.saved_destination = destination(&saved);
    view.resumable = true;
    count_progress(view, &marks);
    Ok(())
}

fn count_progress(view: &mut Snapshot, marks: &[Mark]) {
    view.total = marks.len();
    for mark in marks {
        match mark {
            Mark::Accepted => view.accepted = view.accepted.saturating_add(1),
            Mark::Matched => view.matched = view.matched.saturating_add(1),
            Mark::Pending | Mark::Unresolved => view.unresolved = view.unresolved.saturating_add(1),
            Mark::Open | Mark::Budget { .. } | Mark::Rework { .. } | Mark::Revisit => (),
        }
    }
    view.passed = view.matched.saturating_add(view.accepted);
}

fn initial_endpoint(options: &Options) -> Result<String> {
    if options.dry_run {
        return Ok("Offline simulation".to_owned());
    }
    if let Some(base) = &options.local {
        let _client = canvas::Client::local(base, options.http_version)?;
        return Ok(base.clone());
    }
    Ok("https://canvas.bandwidthyt.com".to_owned())
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Separate the event loop from construction and domain-specific handlers"
)]
impl Runtime {
    pub(crate) fn event(&mut self, message: impl AsRef<str>) {
        let wall = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
        let stamp = wall.as_secs().rem_euclid(86_400);
        let hour = stamp.div_euclid(3600);
        let minute = stamp.div_euclid(60).rem_euclid(60);
        let second = stamp.rem_euclid(60);
        let millis = wall.subsec_millis();
        let elapsed = self
            .dips
            .offset(Instant::now())
            .map_or_else(String::new, |secs| format!(" +{secs}s"));
        self.log(format!(
            "{hour:02}:{minute:02}:{second:02}.{millis:03}Z{elapsed} {}",
            message.as_ref()
        ));
    }

    pub(crate) fn log(&mut self, message: impl Into<String>) {
        let mut text = message.into();
        text.retain(|character| !character.is_control());
        if self.view.logs.len() >= 100 {
            let _ = self.view.logs.remove(0);
        }
        self.view.logs.push(text.chars().take(320).collect());
    }

    pub(crate) fn status(&mut self, message: impl Into<String>) {
        self.log(message);
        self.view.status = self.view.logs.last().cloned().unwrap_or_default();
    }

    pub(crate) fn calibrate(&mut self, cached: Option<Profile>) -> Result<()> {
        ensure!(
            !self.executor.busy() && matches!(self.view.phase, Phase::Idle | Phase::Stopped),
            "Stop current work before calibration"
        );
        self.view.phase = Phase::Calibrating;
        self.local_node.capacity = 0;
        self.refresh_demand();
        self.advertise();
        self.status("Checking compute devices and local profile");
        self.executor
            .calibrate(self.options.threads, !self.options.no_gpu, cached);
        Ok(())
    }

    fn set_profile(&mut self, profile: Profile) {
        self.executor.calibrated();
        self.local_node.busy = self.executor.busy();
        self.local_node.active_rate = 0.0;
        if self.options.threads.is_none() && !self.options.no_gpu {
            self.store.profile(&profile);
        }
        self.local_node.profile = profile;
        // CPU lanes process points sequentially. Their count limits concurrency,
        // not how many cheap points can be queued in one network round trip.
        self.local_node.capacity = MAX_BATCH;
        if let Some(warning) = self.local_node.profile.warning.clone() {
            self.log(warning);
        }
        self.ready();
        self.follow_coordinator();
        self.advertise();
    }
    fn ready(&mut self) {
        if !self.conflict {
            self.view.phase = Phase::Idle;
            self.status(if self.view.coordinator {
                "Ready · open an image or resume"
            } else {
                "Ready · waiting for work"
            });
        }
    }
    fn completed(&mut self, event: Completion) -> Result<()> {
        match event {
            Completion::Calibrated(calibration) => self.set_profile(calibration?),
            Completion::Computed { key, batch, run } => {
                let active = self.executor.finish(&key);
                self.local_node.busy = self.executor.busy();
                if active {
                    match run {
                        Ok(execution) => self.return_batch(batch, execution),
                        Err(error) => self.reject_batch(batch, &error),
                    }
                } else {
                    self.advertise();
                }
            }
        }
        Ok(())
    }

    pub(crate) fn advertise(&mut self) {
        if self.view.coordinator {
            self.local_node.job_active = self.view.phase == Phase::Running;
        }
        if let Some(local) = self
            .view
            .nodes
            .iter_mut()
            .find(|node| node.id == self.local_node.id)
        {
            local.clone_from(&self.local_node);
        }
        if let Some(link) = &self.link {
            let _ = link.advertise(self.local_node.clone());
        }
    }

    fn refresh_queues(&mut self) {
        self.view.queues = if self.view.coordinator {
            self.queue_snapshot()
        } else {
            let leader =
                self.view.nodes.iter().find(|node| {
                    node.connected && node.id != self.local_node.id && node.job_active
                });
            Queues {
                reason: leader.map_or(WaitReason::Unknown, |node| node.wait_reason),
                ..Queues::default()
            }
        };
        self.local_node.wait_reason = self.view.queues.reason;
        if self.view.coordinator {
            self.refresh_peers();
        }
    }

    fn refresh_peers(&mut self) {
        let active = self.view.phase == Phase::Running;
        for node in &mut self.view.nodes {
            if !node.connected || node.id == self.local_node.id {
                continue;
            }
            node.job_active = active;
            node.wait_reason = self.view.queues.reason;
            if node.inflight == 0 {
                node.reserve_ms = 0;
            }
        }
    }

    fn report_job(&mut self) {
        if self.view.phase != Phase::Ready
            && let Some(job) = &self.job
        {
            job.report(&mut self.view);
            if let Some(pipe) = &self.pipeline {
                pipe.report_retries(&mut self.view);
            }
        }
    }

    fn publish(&mut self, sender: &watch::Sender<Snapshot>) {
        self.report_job();
        if let Some(since) = self.active_since {
            self.view.elapsed = since.elapsed().as_secs_f64();
        }
        self.meter.sample(
            &mut self.local_node,
            self.executor.counters(),
            Instant::now(),
        );
        self.refresh_demand();
        self.refresh_queues();
        self.advertise();
        self.refresh_metrics();
        self.view.awake = self.power.held();
        self.dips.sample(Instant::now(), &mut self.view);
        let _previous = sender.send_replace(self.view.clone());
    }

    pub(crate) fn reset_diagnostics(&mut self) {
        self.view.http = model::HttpStats::default();
        self.view.transport = model::TransportStats {
            requested: self.options.http_version,
            ..model::TransportStats::default()
        };
        self.view.performance = model::Performance::default();
        self.store.reset_stats();
        self.waits = Waits::default();
        self.dips = Dips::default();
        self.view.drops.clear();
        self.view.diagnostics = model::Diagnostics::default();
        self.view.lan_ms = [0.0; 3];
    }

    fn observe_idle(&mut self) {
        let now = Instant::now();
        if self.view.phase != Phase::Running
            || !self.view.coordinator
            || self.pipeline.as_ref().is_some_and(Pipeline::watching)
        {
            self.waits.suspend(now);
            return;
        }
        let reason = self.idle_executor().then(|| self.blocking_stage());
        self.waits.observe(now, reason);
    }

    fn refresh_diagnostics(&mut self) {
        self.view.diagnostics.journal = self.store.stats();
        self.view.diagnostics.waits = self.waits.snapshot(Instant::now());
    }

    fn refresh_metrics(&mut self) {
        if self.view.bits > 0 {
            let calibrated: f64 = self
                .view
                .nodes
                .iter()
                .filter(|node| node.connected)
                .map(|node| node.profile.cpu_hps + node.profile.gpu_hps)
                .sum();
            self.view.estimated_ps = calibrated / 2.0_f64.powi(i32::from(self.view.bits));
        }
        self.metrics.refresh(&mut self.view);
        self.refresh_diagnostics();
        self.refresh_http();
        if self.view.phase != Phase::Running {
            self.view.eta = None;
        }
    }

    fn refresh_http(&mut self) {
        let http = &mut self.view.http;
        if let Some(pipe) = &self.pipeline {
            pipe.http_slots(http);
        } else {
            http.pricing.slots.used = 0;
            http.publish.slots.used = 0;
            http.config.slots.used = 0;
            http.board.slots.used = 0;
        }
        if self.view.phase != Phase::Running {
            http.pricing_pressure = 0.0;
            http.publish_pressure = 0.0;
        }
    }

    pub(crate) async fn run(
        &mut self,
        mut commands: mpsc::Receiver<Action>,
        snapshots: watch::Sender<Snapshot>,
    ) -> Result<()> {
        let outcome = self.drive(&mut commands, &snapshots).await;
        self.cancel_publications();
        self.cancel_leases();
        let drained = self.shutdown_writes().await;
        if let Err(error) = outcome {
            drained.with_context(|| format!("Event loop failed: {error:#}"))?;
            return Err(error);
        }
        drained
    }

    async fn drive(
        &mut self,
        commands: &mut mpsc::Receiver<Action>,
        snapshots: &watch::Sender<Snapshot>,
    ) -> Result<()> {
        let mut frame = time::interval(Duration::from_millis(250));
        let mut clock = time::interval(Duration::from_millis(15));
        frame.set_missed_tick_behavior(MissedTickBehavior::Skip);
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        self.publish(snapshots);
        let mut timers = (frame, clock);
        self.power_state();
        while self.cycle(commands, snapshots, &mut timers).await? {
            self.observe_idle();
            self.power_state();
        }
        Ok(())
    }

    fn power_state(&mut self) {
        let demand = power::session(&self.view);
        if let Some(problem) = self.power.update(demand) {
            self.log(problem);
        }
    }

    async fn input(
        &mut self,
        request: Option<Action>,
        snapshots: &watch::Sender<Snapshot>,
    ) -> bool {
        let Some(action) = request.filter(|command| !matches!(command, Action::Quit)) else {
            return false;
        };
        self.pending_resume = None;
        if let Err(error) = self.operator_request(action).await {
            self.status(format!("{error:#}"));
        }
        self.publish(snapshots);
        true
    }

    async fn operator_request(&mut self, action: Action) -> Result<()> {
        if !self.defer_resume(&action) {
            return self.action(action).await;
        }
        self.pending_resume = Some(self.view.phase);
        self.pause_until = None;
        self.recovering = false;
        self.status("Waiting for Canvas receipts before preparing resume");
        Ok(())
    }

    fn defer_resume(&self, action: &Action) -> bool {
        matches!(action, Action::Resume)
            && self.edit.is_none()
            && matches!(self.view.phase, Phase::Paused | Phase::Stopped)
            && self.drain_writes()
    }

    pub(crate) fn blocked(&self) -> bool {
        self.conflict || self.link.as_ref().is_some_and(Link::blocked)
    }

    fn advance_clock(&mut self) -> Result<()> {
        if self.blocked() && !self.conflict {
            self.network(Event::Conflict(true))?;
        }
        self.tick()?;
        if !self.drain_writes()
            && let Some(requested) = self.pending_resume.take()
            && requested == self.view.phase
            && !self.blocked()
            && let Err(error) = self.resume_job()
        {
            self.status(format!("{error:#}"));
        }
        Ok(())
    }

    fn after_compute(&mut self, event: Completion) -> Result<()> {
        self.completed(event)?;
        if self.view.coordinator && self.view.phase == Phase::Running {
            self.advance_clock()?;
        }
        Ok(())
    }

    fn timed_network(&mut self, (event, queue): (Event, Duration)) -> Result<()> {
        let active = self.view.coordinator && self.view.phase == Phase::Running;
        let start = Instant::now();
        let outcome = self.after_network(event);
        if active {
            self.metrics.lan_event(queue, start.elapsed());
        }
        outcome
    }

    fn after_network(&mut self, event: Event) -> Result<()> {
        let changed = matches!(
            event,
            Event::Results { .. }
                | Event::Pull { .. }
                | Event::Undelivered { .. }
                | Event::Declined { .. }
                | Event::Offline(_)
                | Event::Online(_)
        );
        self.network(event)?;
        if changed && self.view.coordinator && self.view.phase == Phase::Running {
            self.advance_clock()?;
        }
        Ok(())
    }

    fn needs_tick(&self) -> bool {
        (self.view.coordinator && self.view.phase == Phase::Running)
            || self.pause_until.is_some()
            || self.pending_resume.is_some()
            || self.edit.is_some()
            || self.drain_writes()
            || !self.deadlines.is_empty()
    }

    async fn cycle(
        &mut self,
        commands: &mut mpsc::Receiver<Action>,
        snapshots: &watch::Sender<Snapshot>,
        timers: &mut (time::Interval, time::Interval),
    ) -> Result<bool> {
        let (frame, clock) = timers;
        let active = self.needs_tick();
        let link = self.link.as_mut();
        tokio::select! {
            biased;
            _ = signal::ctrl_c() => return Ok(false),
            request = commands.recv() => return Ok(self.input(request,snapshots).await),
            _ = frame.tick() => self.publish(snapshots),
            done = self.executor.events.recv() => self.after_compute(done.context("Compute thread stopped")?)?,
            Some(prepared) = self.pending.join_next() => self.preparation_done(prepared?)?,
            Some(done) = self.store.next() => self.committed(done)?,
            _ = clock.tick(), if active => self.advance_clock()?,
            message = receive(link) => self.timed_network(message.context("Cluster channel closed")?)?,
            ready = Pipeline::next(self.pipeline.as_mut()), if self.view.phase==Phase::Running => self.progress(ready?)?,
        }
        Ok(true)
    }
}

async fn receive(link: Option<&mut Link>) -> Option<(Event, Duration)> {
    match link {
        Some(active) => active.recv_timed().await,
        None => pending().await,
    }
}
