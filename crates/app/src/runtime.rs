use crate::{
    Options,
    control::{describe, destination},
    executor::{Completion, Executor},
    paint::Pipeline,
    power::{self, Demand, Inhibitor},
    prepare::Prepared,
};
use anyhow::{Context as _, Result, ensure};
use cluster::{Command, Event, Link};
use engine::{Job, Metrics};
use model::{Action, Node, Phase, Profile, Snapshot};
use num_traits::ToPrimitive as _;
use std::future::pending;
use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    time::{Duration, Instant},
};
use storage::{Mark, Store};

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
use tokio::{
    signal,
    sync::{mpsc, watch},
    task::JoinSet,
    time::{self, MissedTickBehavior},
};

pub(crate) struct Throughput {
    since: Instant,
    cpu: u64,
    gpu: u64,
}

impl Throughput {
    const fn new(since: Instant) -> Self {
        Self {
            since,
            cpu: 0,
            gpu: 0,
        }
    }

    pub(crate) const fn record(&mut self, cpu: u64, gpu: u64) {
        self.cpu = self.cpu.saturating_add(cpu);
        self.gpu = self.gpu.saturating_add(gpu);
    }

    fn sample(&mut self, node: &mut Node) {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.since);
        if elapsed >= Duration::from_secs(1) {
            let rate = |count: u64| count.to_f64().unwrap_or_default() / elapsed.as_secs_f64();
            node.cpu_hps = rate(self.cpu);
            node.gpu_hps = rate(self.gpu);
            *self = Self::new(now);
        }
    }
}

type PreviewOrigin = (Phase, bool);
type Session = (Ipv4Addr, Option<Link>, Snapshot);

pub(crate) struct Runtime {
    pub options: Options,
    pub store: Store,
    pub view: Snapshot,
    pub local_node: Node,
    pub interface: Ipv4Addr,
    pub link: Option<Link>,
    pub deadlines: BTreeMap<String, Instant>,
    pub executor: Executor,
    pub metrics: Metrics,
    pub meter: Throughput,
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
    pub pending_resume: Option<Phase>,
    pub next_node: usize,
    pub retries: u32,
    pub invalid: u8,
    pub remote_active: bool,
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
        app.log(format!("Discovery on {interface} · trusted LAN only"));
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
            store,
            view,
            local_node,
            interface,
            link,
            deadlines: BTreeMap::new(),
            executor: Executor::new()?,
            metrics: Metrics::new()?,
            meter: Throughput::new(Instant::now()),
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
            pending_resume: None,
            next_node: 0,
            retries: 0,
            invalid: 0,
            remote_active: false,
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
    let author = saved_author(options, store)?;
    let mut view = Snapshot {
        coordinator,
        name: local_node.name.clone(),
        author,
        endpoint: initial_endpoint(options)?,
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
            Mark::Open | Mark::Budget { .. } => (),
        }
    }
    view.passed = view.matched.saturating_add(view.accepted);
}

fn initial_endpoint(options: &Options) -> Result<String> {
    if options.dry_run {
        return Ok("Offline simulation".to_owned());
    }
    if let Some(base) = &options.local {
        let _client = canvas::Client::local(base)?;
        return Ok(base.clone());
    }
    Ok("https://canvas.bandwidthyt.com".to_owned())
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Separate the event loop from construction and domain-specific handlers"
)]
impl Runtime {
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

    pub(crate) fn send(&self, command: Command) -> bool {
        self.link
            .as_ref()
            .is_some_and(|link| link.commands.try_send(command).is_ok())
    }

    pub(crate) fn calibrate(&mut self, cached: Option<Profile>) -> Result<()> {
        ensure!(
            !self.executor.busy() && matches!(self.view.phase, Phase::Idle | Phase::Stopped),
            "Stop current work before calibration"
        );
        self.view.phase = Phase::Calibrating;
        self.status("Checking compute devices and local profile");
        self.executor
            .calibrate(self.options.threads, !self.options.no_gpu, cached);
        Ok(())
    }

    fn set_profile(&mut self, profile: Profile) -> Result<()> {
        self.executor.calibrated();
        if self.options.threads.is_none() && !self.options.no_gpu {
            self.store.set("profile", &profile)?;
        }
        self.local_node.profile = profile;
        self.local_node.capacity = capacity(&self.local_node.profile);
        if let Some(warning) = self.local_node.profile.warning.clone() {
            self.log(warning);
        }
        self.ready();
        self.advertise();
        Ok(())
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
            Completion::Calibrated(calibration) => self.set_profile(calibration?)?,
            Completion::Computed { key, run } => {
                let active = self.executor.finish(&key);
                self.local_node.busy = self.executor.busy();
                if active {
                    match run {
                        Ok(execution) => self.return_batch(execution)?,
                        Err(error) => self.reject_batch(&error),
                    }
                } else {
                    self.advertise();
                }
            }
        }
        Ok(())
    }

    fn reject_batch(&mut self, error: &anyhow::Error) {
        self.view.errors = self.view.errors.saturating_add(1);
        let _ = self.deadlines.remove(&self.local_node.id);
        if self.view.coordinator {
            if let Some(job) = &mut self.job {
                job.revoke(&self.local_node.id);
            }
        } else {
            self.cancel_leases();
        }
        self.status(format!("Compute batch failed: {error:#}"));
        self.advertise();
    }

    pub(crate) fn advertise(&mut self) {
        if let Some(local) = self
            .view
            .nodes
            .iter_mut()
            .find(|node| node.id == self.local_node.id)
        {
            local.clone_from(&self.local_node);
        }
        let _ = self.send(Command::Stats(self.local_node.clone()));
    }

    fn publish(&mut self, sender: &watch::Sender<Snapshot>) {
        if let Some(job) = &self.job {
            job.report(&mut self.view);
        }
        if let Some(since) = self.active_since {
            self.view.elapsed = since.elapsed().as_secs_f64();
        }
        self.meter.sample(&mut self.local_node);
        self.advertise();
        self.refresh_metrics();
        let _previous = sender.send_replace(self.view.clone());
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
        if self.view.phase != Phase::Running {
            self.view.eta = None;
        }
    }

    pub(crate) async fn run(
        &mut self,
        mut commands: mpsc::Receiver<Action>,
        snapshots: watch::Sender<Snapshot>,
    ) -> Result<()> {
        let mut frame = time::interval(Duration::from_millis(250));
        let mut clock = time::interval(Duration::from_millis(15));
        frame.set_missed_tick_behavior(MissedTickBehavior::Skip);
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        self.publish(&snapshots);
        let mut timers = (frame, clock);
        self.power_state();
        while self.cycle(&mut commands, &snapshots, &mut timers).await? {
            self.power_state();
        }
        self.cancel_publications();
        self.cancel_leases();
        self.shutdown_writes().await
    }

    fn power_state(&mut self) {
        let demand = if !self.view.coordinator && self.view.phase == Phase::Idle {
            Demand::BetweenBatches
        } else {
            power::hold(self.view.phase)
        };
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

    fn after_network(&mut self, event: Event) -> Result<()> {
        let changed = matches!(
            event,
            Event::Results { .. } | Event::Declined { .. } | Event::Offline(_) | Event::Online(_)
        );
        self.network(event)?;
        if changed && self.view.coordinator && self.view.phase == Phase::Running {
            self.advance_clock()?;
        }
        Ok(())
    }

    fn needs_tick(&self) -> bool {
        self.view.phase == Phase::Running
            || self.pause_until.is_some()
            || self.pending_resume.is_some()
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
            _ = clock.tick(), if active => self.advance_clock()?,
            message = receive(link) => self.after_network(message.context("Cluster channel closed")?)?,
            ready = Pipeline::next(self.pipeline.as_mut()), if self.view.phase==Phase::Running => self.progress(ready?)?,
        }
        Ok(true)
    }
}

pub(crate) fn capacity(profile: &Profile) -> u32 {
    if profile.gpu {
        64
    } else {
        u32::try_from(profile.threads.saturating_mul(4).clamp(1, 64)).unwrap_or(64)
    }
}

async fn receive(link: Option<&mut Link>) -> Option<Event> {
    match link {
        Some(active) => active.events.recv().await,
        None => pending().await,
    }
}
