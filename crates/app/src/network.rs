mod flights;

use crate::{paint::Pipeline, runtime::Runtime};
use anyhow::{Error, Result};
use cluster::{Event, Link};
use compute::Execution;
use engine::Job;
use flights::Flight;
pub(crate) use flights::Flights;
use model::{BatchKey, Node, Outcome, Phase, WINDOW, Work};
use num_traits::ToPrimitive as _;
use std::time::{Duration, Instant};

const LEASE: Duration = Duration::from_secs(12);
const MAX_PEERS: usize = 64;
pub(crate) const MAX_BATCH: u32 = 64;
const TARGET_SECONDS: f64 = 0.25;
const CALIBRATION_KIB: f64 = 1_024.0;

// Wall-time CPU/GPU samples include idle time and can mix differently priced
// challenges. Both the live active rate and the fallback use KiB × attempts/s.
fn bandwidth(node: &Node) -> f64 {
    if node.active_rate.is_finite() && node.active_rate > 0.0 {
        node.active_rate
    } else {
        (node.profile.cpu_hps + node.profile.gpu_hps) * CALIBRATION_KIB
    }
}

fn weight(node: &Node) -> f64 {
    bandwidth(node) / (1.0 + node.rtt_ms / 1_000.0 / TARGET_SECONDS)
}

fn budget(node: &Node, queued: f64, job: &Job) -> Option<u64> {
    // The reserve shares a serial executor with the current batch. Deduct
    // its outstanding cost and reserve half the remaining time for variance.
    let latency = node.rtt_ms / 1_000.0;
    let rate = bandwidth(node);
    let target = latency.mul_add(4.0, TARGET_SECONDS) * rate;
    let remaining = (LEASE.as_secs_f64() - latency).mul_add(rate, -queued);
    // An idle worker must be allowed to try a single costly slice. A
    // speculative reserve can wait for the executor instead of wasting it.
    if queued > 0.0 && rate > 0.0 && remaining < job.next_cost()?.to_f64()? {
        return None;
    }
    Some(target.min(remaining * 0.5).to_u64().unwrap_or_default())
}

#[derive(Default)]
struct Ready {
    slot: usize,
    workers: usize,
    weight: f64,
    first: Option<usize>,
    reserve: usize,
}

impl Ready {
    fn cursor(&mut self, index: usize) -> usize {
        let next = index.saturating_add(1);
        let after_first = *self.first.get_or_insert(next);
        // Rotate the extra share even when everyone got a batch.
        if self.workers == 0 { after_first } else { next }
    }

    fn share(&mut self, node: &Node, available: usize) -> usize {
        let speed = weight(node);
        let share = match self.workers {
            1 => available,
            _ if self.weight > 0.0 => (available.to_f64().unwrap_or_default() * speed
                / self.weight)
                .round()
                .to_usize()
                .unwrap_or_default(),
            _ => available.div_ceil(self.workers),
        };
        self.weight -= speed;
        self.workers = self.workers.saturating_sub(1);
        // Reserve one item per later worker. For smaller bursts the rotating
        // cursor chooses who gets the next item, regardless of speed.
        let capacity = usize::try_from(node.capacity.min(MAX_BATCH)).unwrap_or_default();
        let limit = share.min(available.saturating_sub(self.workers)).max(1);
        capacity.min(limit)
    }

    fn take(&mut self, node: &Node, job: &mut Job, queued: f64) -> Vec<Work> {
        let limit = self.share(node, job.available().saturating_sub(self.reserve));
        let Some(units) = budget(node, queued, job) else {
            return Vec::new();
        };
        job.assign_within(&node.id, limit, units)
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "Runtime groups LAN transitions in this module"
)]
impl Runtime {
    #[expect(
        clippy::too_many_lines,
        reason = "Exhaustive LAN event dispatch keeps all protocol variants visible together"
    )]
    pub(crate) fn network(&mut self, event: Event) -> Result<()> {
        match event {
            Event::Notice(message) => self.log(message),
            Event::Conflict(true) if !self.conflict => self.stop_for_conflict()?,
            Event::Conflict(false) => self.resolve_conflict(),
            Event::Conflict(true) => (),
            Event::Online(node) => self.online(node),
            Event::Stats(node) => self.stats(node),
            Event::Offline(identity) => self.offline(&identity),
            Event::Assigned {
                items: batch,
                until,
            } => self.receive_work(batch, until),
            Event::Expired(key) => self.expired_assignment(key),
            Event::Declined {
                node,
                generation,
                id: first,
            } => self.declined(&node, BatchKey { generation, first }),
            Event::Results {
                node,
                items: answers,
            } => self.receive_results(Some(&node), &answers),
        }
        Ok(())
    }

    fn link_blocked(&self) -> bool {
        self.link.as_ref().is_some_and(Link::blocked)
    }

    fn stop_for_conflict(&mut self) -> Result<()> {
        self.conflict = true;
        self.pause(Phase::Conflict)?;
        self.status("Multiple coordinators detected · stop one or join as worker");
        Ok(())
    }

    fn resolve_conflict(&mut self) {
        let cleared = self.link.as_ref().is_some_and(Link::acknowledge_clear);
        if !cleared || !self.conflict {
            return;
        }
        self.conflict = false;
        self.view.phase = if self.executor.calibrating() {
            Phase::Calibrating
        } else if self.view.resumable {
            Phase::Paused
        } else {
            Phase::Idle
        };
        self.status(if self.view.coordinator {
            "Coordinator conflict resolved · resume manually"
        } else {
            "Coordinator conflict resolved · waiting for work"
        });
    }

    fn online(&mut self, mut peer: Node) {
        if peer.id == self.local_node.id {
            return;
        }
        self.deadlines.disconnect(&peer.id, self.job.as_mut());
        self.log(format!("{} connected", peer.name));
        peer.connected = true;
        if self.view.coordinator {
            self.deadlines.refresh(&mut peer);
        } else {
            self.replace_coordinator();
        }
        self.register(peer);
        self.follow_coordinator();
    }

    fn register(&mut self, peer: Node) {
        let nodes = &mut self.view.nodes;
        if let Some(stored) = nodes.iter_mut().find(|node| node.id == peer.id) {
            *stored = peer;
        } else if nodes.len() <= MAX_PEERS {
            nodes.push(peer);
        } else if let Some(slot) = nodes.iter_mut().find(|node| !node.connected) {
            *slot = peer;
        } else {
            return;
        }
        self.advertise();
    }

    fn stats(&mut self, mut peer: Node) {
        let Some(stored) = self.view.nodes.iter_mut().find(|node| node.id == peer.id) else {
            return;
        };
        if !stored.connected || peer.id == self.local_node.id {
            return;
        }
        if peer.rtt_ms.is_finite() && peer.rtt_ms > 0.0 {
            self.metrics.lan(peer.rtt_ms);
        }
        peer.connected = true;
        if self.view.coordinator {
            // Statistics can lag both assignment and completion by a heartbeat.
            self.deadlines.refresh(&mut peer);
        }
        *stored = peer;
        self.follow_coordinator();
    }

    fn follow_coordinator(&mut self) {
        if self.view.coordinator || !self.deadlines.is_empty() || !self.ready_for_work() {
            return;
        }
        let active = self
            .view
            .nodes
            .iter()
            .any(|node| node.id != self.local_node.id && node.connected && node.job_active);
        if self.local_node.job_active != active {
            self.local_node.job_active = active;
            self.worker_phase();
        }
    }

    fn replace_coordinator(&mut self) {
        self.cancel_leases();
        for peer in &mut self.view.nodes {
            if peer.id != self.local_node.id && peer.connected {
                mark_offline(peer);
            }
        }
    }

    fn offline(&mut self, identity: &str) {
        let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) else {
            return;
        };
        if !peer.connected || identity == self.local_node.id {
            return;
        }
        mark_offline(peer);
        if self.view.coordinator {
            self.deadlines.disconnect(identity, self.job.as_mut());
        } else {
            self.cancel_leases();
        }
        self.log(format!("Node {identity} offline"));
    }

    fn ready_for_work(&self) -> bool {
        !self.conflict
            && !self.link_blocked()
            && !self.executor.calibrating()
            && self.local_node.capacity > 0
            && self
                .view
                .nodes
                .iter()
                .any(|node| node.connected && node.id != self.local_node.id)
    }

    fn receive_work(&mut self, batch: Vec<Work>, until: Instant) {
        if self.view.coordinator {
            return;
        }
        let Some(flight) = Flight::new(&batch, until) else {
            self.cancel_leases();
            return;
        };
        let existing = self.deadlines.get(&self.local_node.id, flight.key);
        if until <= Instant::now() || existing.is_some() {
            return;
        }
        if !self.ready_for_work() || !self.launch(flight, batch) {
            self.decline_local(flight.key);
            return;
        }
        self.local_node.job_active = true;
        self.worker_phase();
        self.advertise();
    }

    fn worker_phase(&mut self) {
        if !matches!(self.view.phase, Phase::Running | Phase::Idle) {
            return;
        }
        let status = if self.local_node.job_active {
            self.view.phase = Phase::Running;
            if self.local_node.busy {
                "Computing for coordinator"
            } else {
                "Ready · waiting for work"
            }
        } else {
            self.view.phase = Phase::Idle;
            "Waiting for coordinator"
        };
        status.clone_into(&mut self.view.status);
    }

    fn launch(&mut self, flight: Flight, batch: Vec<Work>) -> bool {
        if !self.deadlines.reserve(&mut self.local_node, flight) {
            return false;
        }
        if self
            .executor
            .dispatch(&self.local_node.profile, batch, flight.until)
        {
            return true;
        }
        let _ = self.deadlines.remove(&self.local_node.id, flight.key);
        self.deadlines.refresh(&mut self.local_node);
        false
    }

    fn receive_results(&mut self, remote: Option<&str>, answers: &[Outcome]) {
        if !self.can_issue() {
            return;
        }
        let identity = remote.unwrap_or(&self.local_node.id);
        let Some(first) = answers.first() else { return };
        let Some(flight) = self.deadlines.get(identity, first.into()) else {
            return;
        };
        if flight.until <= Instant::now() {
            self.expire();
            return;
        }
        if let (Some(job), Some(pipe)) = (&mut self.job, &mut self.pipeline)
            && job.resolve_batch(identity, answers, |candidate| pipe.verify(candidate))
        {
            let _ = self.deadlines.remove(identity, flight.key);
            self.refresh_peer(remote);
        }
    }

    fn refresh_peer(&mut self, remote: Option<&str>) {
        if let Some(identity) = remote
            && let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity)
        {
            self.deadlines.refresh(peer);
        }
    }

    pub(crate) fn return_batch(&mut self, batch: BatchKey, execution: Execution) {
        if self.deadlines.get(&self.local_node.id, batch).is_none() {
            return;
        }
        if execution.outcomes.first().map(BatchKey::from) != Some(batch) {
            self.reject_batch(batch, &Error::msg("Mismatched batch completion"));
            return;
        }
        if self.view.coordinator {
            self.receive_results(None, &execution.outcomes);
        } else {
            self.return_remote(batch, execution.outcomes);
        }
        self.refresh_local();
        if let Some(warning) = execution.warning {
            self.fallback(warning);
        }
        self.advertise();
    }

    fn refresh_local(&mut self) {
        self.deadlines.refresh(&mut self.local_node);
        self.local_node.busy = self.executor.busy();
        if !self.view.coordinator {
            self.worker_phase();
        }
    }

    fn return_remote(&mut self, key: BatchKey, answers: Vec<Outcome>) {
        let valid = self
            .deadlines
            .remove(&self.local_node.id, key)
            .is_some_and(|flight| flight.until > Instant::now());
        if valid
            && !self.blocked()
            && !self
                .link
                .as_ref()
                .is_some_and(|link| link.return_batch(answers))
        {
            self.log("Coordinator unavailable, result lease will expire");
        }
    }

    fn decline_local(&mut self, key: BatchKey) {
        if !self.link.as_ref().is_some_and(|link| link.decline(key)) {
            self.log("Coordinator unavailable, declined lease will expire");
        }
    }

    pub(crate) fn reject_batch(&mut self, batch: BatchKey, error: &Error) {
        if self.deadlines.remove(&self.local_node.id, batch).is_none() {
            return;
        }
        if self.view.coordinator {
            if let Some(job) = &mut self.job {
                job.revoke_batch(&self.local_node.id, batch);
            }
        } else {
            self.decline_local(batch);
        }
        self.refresh_local();
        self.view.errors = self.view.errors.saturating_add(1);
        self.status(format!("Compute batch failed: {error:#}"));
        self.advertise();
    }

    fn fallback(&mut self, warning: String) {
        let profile = &mut self.local_node.profile;
        profile.gpu = false;
        profile.gpu_hps = 0.0;
        profile.threads = profile.threads.max(1);
        "CPU".clone_into(&mut profile.device);
        profile.warning = Some(
            warning
                .chars()
                .filter(|chr| !chr.is_control())
                .take(512)
                .collect(),
        );
        self.local_node.active_rate = 0.0;
        if self.options.threads.is_none() && !self.options.no_gpu {
            self.store.profile(profile);
        }
        self.status(warning);
    }

    pub(crate) fn cancel_leases(&mut self) {
        self.power.release();
        self.executor.cancel();
        self.deadlines.clear(self.job.as_mut());
        self.local_node.job_active = false;
        self.refresh_local();
        for peer in &mut self.view.nodes {
            if self.view.coordinator || peer.id == self.local_node.id {
                self.deadlines.refresh(peer);
            }
        }
        if self.view.coordinator && self.link.as_ref().is_some_and(|link| !link.cancel()) {
            self.log("LAN busy, remote leases will expire");
        }
    }

    fn expired_assignment(&mut self, key: BatchKey) {
        if !self.view.coordinator && self.deadlines.remove(&self.local_node.id, key).is_some() {
            self.executor.cancel_batch(key);
            self.refresh_local();
            self.advertise();
        }
    }

    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        while let Some((identity, key)) = self.deadlines.expired(now) {
            let _ = self.deadlines.remove(&identity, key);
            if let Some(job) = &mut self.job {
                job.revoke_batch(&identity, key);
            }
            if identity == self.local_node.id {
                self.executor.cancel_batch(key);
                self.refresh_local();
                self.advertise();
            } else {
                self.refresh_peer(Some(&identity));
            }
            self.log(format!("Lease expired: {identity}"));
        }
    }

    fn eligible(&self, node: &Node, slot: usize) -> bool {
        node.connected
            && node.capacity > 0
            && node.rtt_ms < LEASE.as_secs_f64() * 1_000.0
            && (node.id != self.local_node.id || !self.executor.calibrating())
            && self.deadlines.for_node(&node.id).count() == slot
    }

    fn can_issue(&self) -> bool {
        self.view.coordinator
            && self.view.phase == Phase::Running
            && !self.conflict
            && !self.link_blocked()
    }

    fn ready_pool(&self, slot: usize) -> Ready {
        let mut ready = Ready {
            slot,
            ..Ready::default()
        };
        for node in &self.view.nodes {
            if self.eligible(node, slot) {
                ready.workers = ready.workers.saturating_add(1);
                ready.weight += weight(node);
            }
        }
        if slot == 0
            && let Some(job) = &self.job
        {
            // Leave work for a second pass, never at the cost of a first assignment.
            let available = job.available();
            let primary = ready.workers.max(available.div_ceil(WINDOW));
            ready.reserve = available.saturating_sub(primary);
        }
        ready
    }

    pub(crate) fn distribute(&mut self) {
        if !self.can_issue() {
            return;
        }
        let start = self.next_node.min(self.view.nodes.len());
        for slot in 0..WINDOW {
            let available = self.job.as_ref().map_or(0, Job::available);
            if available == 0 {
                self.deadlines.stop_collecting();
                return;
            }
            let mut ready = self.ready_pool(slot);
            if slot != 0 && self.collecting(&ready, available, Instant::now()) {
                return;
            }
            self.serve(start, &mut ready);
        }
    }

    fn collecting(&mut self, ready: &Ready, available: usize, now: Instant) -> bool {
        let pricing = self.pipeline.as_ref().map_or(0, Pipeline::pricing);
        let waiting = if pricing == 0 { 0 } else { ready.workers };
        self.deadlines.collecting(now, available, waiting)
    }

    fn serve(&mut self, start: usize, remaining: &mut Ready) {
        for index in (start..self.view.nodes.len()).chain(0..start) {
            if remaining.workers == 0
                || self
                    .job
                    .as_ref()
                    .is_none_or(|job| job.available() <= remaining.reserve)
            {
                break;
            }
            if self.offer_batch(index, remaining) {
                self.next_node = remaining.cursor(index);
            }
        }
    }

    fn offer_batch(&mut self, index: usize, remaining: &mut Ready) -> bool {
        let Some(node) = self.view.nodes.get(index) else {
            return false;
        };
        if !self.eligible(node, remaining.slot) {
            return false;
        }
        let (Some(job), Some(until)) = (&mut self.job, Instant::now().checked_add(LEASE)) else {
            return false;
        };
        let batch = remaining.take(node, job, self.deadlines.queued(&node.id));
        let Some(flight) = Flight::new(&batch, until) else {
            return false;
        };
        if node.id == self.local_node.id {
            self.assign_local(flight, batch);
        } else {
            self.assign_remote(index, flight, batch);
        }
        true
    }

    fn assign_local(&mut self, flight: Flight, batch: Vec<Work>) {
        if !self.launch(flight, batch)
            && let Some(active) = &mut self.job
        {
            active.revoke_batch(&self.local_node.id, flight.key);
        }
    }

    fn assign_remote(&mut self, index: usize, flight: Flight, batch: Vec<Work>) {
        let Some(peer) = self.view.nodes.get_mut(index) else {
            return;
        };
        if !self.deadlines.reserve(peer, flight)
            || !self
                .link
                .as_ref()
                .is_some_and(|link| link.assign(peer.id.clone(), batch, flight.until))
        {
            let _ = self.deadlines.remove(&peer.id, flight.key);
            self.deadlines.refresh(peer);
            peer.capacity = 0;
            if let Some(job) = &mut self.job {
                job.revoke_batch(&peer.id, flight.key);
            }
        }
    }

    fn declined(&mut self, identity: &str, key: BatchKey) {
        if !self.view.coordinator || self.deadlines.remove(identity, key).is_none() {
            return;
        }
        if let Some(job) = &mut self.job {
            job.revoke_batch(identity, key);
        }
        // Wait for a fresh advertisement before issuing more; an active sibling
        // can still return its result while capacity is closed.
        if let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) {
            peer.capacity = 0;
            self.deadlines.refresh(peer);
        }
    }
}

const fn mark_offline(node: &mut Node) {
    node.connected = false;
    node.busy = false;
    node.inflight = 0;
    node.job_active = false;
    node.cpu_hps = 0.0;
    node.gpu_hps = 0.0;
    node.active_rate = 0.0;
    node.utilization = 0.0;
}

#[cfg(test)]
mod tests {
    use super::{Flight, Flights, LEASE, Ready, Runtime};
    use crate::{executor::Completion, paint::Pipeline};
    use canvas::Client;
    use cluster::Event;
    use engine::Job;
    use model::{BatchKey, Board, Challenge, Node, Outcome, Phase, Pixel, Work};
    use std::{
        path::Path,
        time::{Duration, Instant},
    };
    use storage::{Checkpoint, Mark, Store};
    use tokio::time::timeout;

    fn app() -> Runtime {
        let store = Store::open(Path::new(":memory:")).expect("in-memory state");
        Runtime::isolated(store).expect("isolated runtime")
    }

    fn deadline() -> Instant {
        Instant::now().checked_add(LEASE).expect("short lease")
    }

    const PRICE: Challenge = Challenge {
        epoch: [0; 16],
        bits: 8,
        kib: 1_024,
    };

    fn pixel(column: u16) -> Pixel {
        Pixel {
            x: column,
            ..Pixel::default()
        }
    }

    fn priced(count: u16, price: Challenge) -> Job {
        let saved = Checkpoint {
            board_size: (count.into(), 1),
            pixels: (0..count).map(pixel).collect(),
            ..Checkpoint::default()
        };
        let size = usize::from(count);
        let board = Board {
            width: count.into(),
            height: 1,
            rgb: vec![[1; 3]; size],
            heat: None,
        };
        let mut job = Job::restore(saved, vec![Mark::Open; size], &board).expect("open targets");
        for target in job.fetch(size) {
            job.offer(target, price);
        }
        job
    }

    fn lease(job: &mut Job) -> Outcome {
        let work = job.assign("worker", 1).pop().expect("available work");
        no_nonce(&work)
    }

    fn staged_job() -> Job {
        priced(1, Challenge { kib: 64, ..PRICE })
    }

    fn remote(rate: f64, latency: f64) -> Node {
        Node {
            id: "worker".into(),
            capacity: 64,
            cpu_hps: rate,
            active_rate: rate * 1_024.0,
            rtt_ms: latency,
            ..Node::default()
        }
    }

    fn coordinator(peer: Node, measured: f64) -> Runtime {
        let mut runtime = app();
        runtime.local_node.capacity = 64;
        runtime.local_node.profile.threads = 1;
        runtime.local_node.profile.cpu_hps = 32_768.0;
        runtime.local_node.gpu_hps = measured;
        runtime.local_node.active_rate = measured * 1_024.0;
        runtime.network(Event::Online(peer)).expect("connected");
        runtime.view.phase = Phase::Running;
        runtime
    }

    fn local_share(peer: Node, measured: f64, price: Challenge, count: u16) -> usize {
        let mut runtime = coordinator(peer, measured);
        runtime.view.kib = price.kib;
        let mut ready = runtime.ready_pool(0);
        ready
            .take(&runtime.local_node, &mut priced(count, price), 0.0)
            .len()
    }

    #[tokio::test]
    async fn single_pixel_bursts_rotate_even_to_the_slowest_worker() {
        let mut runtime = coordinator(remote(1.0, 0.0), 0.0);
        runtime.job = Some(staged_job());
        runtime.distribute();
        let peer = |app: &Runtime| app.view.nodes.last().expect("peer").capacity;
        assert!(peer(&runtime) > 0, "local node got the first pixel");
        let event = completion(&mut runtime).await;
        let Completion::Computed { key, .. } = event else {
            panic!("expected local computation");
        };
        assert!(
            runtime.executor.finish(&key),
            "local worker available again"
        );
        runtime.cancel_leases();
        runtime.job = Some(staged_job());
        runtime.distribute();
        // No LAN link in this runtime: the offer is declined and closes capacity.
        assert_eq!(peer(&runtime), 0, "the peer got first refusal this time");
    }

    #[test]
    fn latency_amortization_stays_within_the_lease_and_advertised_capacity() {
        let batch_size = |latency, capacity| {
            let mut peer = remote(4_096.0, latency);
            peer.profile.cpu_hps = 4_096.0;
            peer.capacity = capacity;
            let mut runtime = app();
            runtime.online(peer.clone());
            runtime
                .ready_pool(0)
                .take(&peer, &mut priced(128, PRICE), 0.0)
                .len()
        };
        let local = batch_size(0.0, 64);
        let distant = batch_size(250.0, 64);
        assert!(distant > local, "amortize RTT with a backlog");
        assert!(batch_size(11_750.0, 64) <= 4, "allow time for the reply");
        assert_eq!(batch_size(250.0, 2), 2, "respect worker capacity");
        assert_eq!(batch_size(2_000.0, 4_096), 64, "protocol cap");
    }

    #[test]
    fn cheap_hashes_do_not_inflate_the_lease_budget() {
        let price = Challenge {
            bits: 10,
            kib: 64,
            ..PRICE
        };
        let mut runtime = app();
        runtime.view.kib = price.kib;
        let mut peer = remote(1_024.0, 2_000.0);
        peer.profile.cpu_hps = 64.0;
        peer.active_rate = 0.0;
        for measured in [1_024.0, 16_384.0] {
            peer.cpu_hps = measured;
            runtime.online(peer.clone());
            let batch = runtime
                .ready_pool(0)
                .take(&peer, &mut priced(64, price), 0.0);
            // At 64 × 1024 KiB/s a 1024-attempt, 64 KiB slice takes one second.
            assert_eq!(batch.len(), 5, "half of the 10 s left after RTT");
        }
    }

    #[test]
    fn equal_throughput_at_different_hash_costs_has_equal_weight() {
        let cheap = Challenge { kib: 64, ..PRICE };
        let mut peer = remote(524_288.0, 0.0);
        peer.active_rate = peer.cpu_hps * f64::from(cheap.kib);
        let share = local_share(peer, 0.0, cheap, 16);
        assert_eq!(share, 8, "524288 at 64 KiB equals 32768 at 1024 KiB");
    }

    #[test]
    fn faster_nodes_receive_more_without_starving_the_last_peer() {
        let equal = local_share(remote(32_768.0, 0.0), 0.0, PRICE, 16);
        let faster = local_share(remote(32_768.0, 0.0), 131_072.0, PRICE, 16);
        let delayed = local_share(remote(32_768.0, 250.0), 0.0, PRICE, 16);
        assert_eq!(equal, 8, "use calibration before the first sample");
        assert!(
            faster > equal && faster < 16,
            "apply measured GPU throughput"
        );
        assert!(
            delayed > equal && delayed < 16,
            "latency matters on a short queue"
        );
        assert_eq!(local_share(remote(1.0, 0.0), 0.0, PRICE, 2), 1, "one each");
    }

    #[test]
    fn expensive_challenges_shrink_batches_without_waiting_for_more_work() {
        let cheap = local_share(remote(32_768.0, 0.0), 0.0, PRICE, 64);
        let hard = Challenge { bits: 10, ..PRICE };
        let heavy = Challenge {
            kib: 8_192,
            ..PRICE
        };
        assert!(
            local_share(remote(32_768.0, 0.0), 0.0, hard, 64) < cheap,
            "attempts"
        );
        assert!(
            local_share(remote(32_768.0, 0.0), 0.0, heavy, 64) < cheap,
            "memory"
        );
        assert_eq!(
            local_share(remote(32_768.0, 0.0), 0.0, heavy, 1),
            1,
            "last pixel"
        );
    }

    fn assign_peer(runtime: &mut Runtime, until: Instant) -> Outcome {
        let current = lease(runtime.job.as_mut().expect("job"));
        let flight = Flight {
            key: BatchKey::from(&current),
            until,
            units: 16_384.0,
        };
        let peer = runtime.view.nodes.last_mut().expect("peer");
        assert!(runtime.deadlines.reserve(peer, flight), "available slot");
        current
    }

    fn active_peer(peer: &Node, count: u16) -> (Runtime, Outcome) {
        let mut runtime = app();
        runtime.online(peer.clone());
        runtime.view.phase = Phase::Running;
        runtime.pipeline = Some(Pipeline::new(Client::dry()));
        runtime.job = Some(priced(count, Challenge { kib: 64, ..PRICE }));
        let current = assign_peer(&mut runtime, deadline());
        (runtime, current)
    }

    #[tokio::test]
    async fn lease_state_wins_over_delayed_statistics() {
        let mut peer = remote(4_096.0, 2.0);
        let (mut runtime, current) = active_peer(&peer, 1);
        runtime.stats(peer.clone());
        assert!(
            runtime.view.nodes.last().expect("worker").busy,
            "active lease"
        );
        runtime.receive_results(Some(&peer.id), &[current]);
        assert_eq!(runtime.ready_pool(0).workers, 1, "immediate reuse");
        peer.busy = true;
        runtime.stats(peer);
        assert_eq!(runtime.ready_pool(0).workers, 1, "ignore old busy sample");
        assert!(
            !runtime.view.nodes.last().expect("worker").busy,
            "lease finished"
        );
    }

    fn declined(reply: Outcome) -> Event {
        Event::Declined {
            node: "worker".into(),
            generation: reply.generation,
            id: reply.id,
        }
    }

    #[test]
    fn round_trip_longer_than_the_lease_spends_no_slice() {
        let mut runtime = app();
        let mut peer = remote(10_000.0, 12_001.0);
        runtime.online(peer.clone());
        runtime.view.phase = Phase::Running;
        runtime.job = Some(staged_job());
        runtime.distribute();
        let job = runtime.job.as_mut().expect("job");
        assert!(
            job.changes().is_empty(),
            "no charge for an impossible round trip"
        );
        peer.rtt_ms = 1.0;
        runtime.stats(peer);
        assert_eq!(runtime.ready_pool(0).workers, 1, "link recovered");
    }

    #[test]
    fn queue_rejection_waits_for_a_fresh_advertisement() {
        let mut runtime = app();
        let peer = remote(0.0, 0.0);
        runtime
            .network(Event::Online(peer.clone()))
            .expect("connected");
        runtime.view.phase = Phase::Running;
        runtime.job = Some(staged_job());
        runtime.distribute();
        assert_eq!(
            runtime.ready_pool(0).workers,
            0,
            "do not retry on every tick"
        );
        runtime
            .network(Event::Stats(peer))
            .expect("next advertisement");
        assert_eq!(runtime.ready_pool(0).workers, 1, "peer ready to retry");
        let job = runtime.job.expect("active job");
        assert_eq!(job.available(), 1, "work returned to the queue");
    }

    #[test]
    fn late_decline_cannot_revoke_another_lease() {
        let mut runtime = app();
        runtime.online(remote(10.0, 0.0));
        runtime.job = Some(staged_job());
        let current = assign_peer(&mut runtime, deadline());
        let stale = Outcome {
            id: !current.id,
            ..current
        };
        runtime.network(declined(stale)).expect("stale decline");
        assert!(!runtime.deadlines.is_empty(), "replacement kept");
        runtime.network(declined(current)).expect("decline");
        assert!(runtime.deadlines.is_empty(), "current lease released");
        let resumed = runtime.job.expect("active job");
        assert_eq!(resumed.available(), 1, "rejected batch ready for reissue");
    }

    fn worker() -> Runtime {
        let mut runtime = app();
        runtime.view.coordinator = false;
        runtime.view.phase = Phase::Idle;
        runtime.local_node.capacity = 1;
        runtime.local_node.profile.threads = 1;
        let leader = Node {
            id: "leader".into(),
            ..Node::default()
        };
        runtime.network(Event::Online(leader)).expect("connected");
        runtime
    }

    fn assignment(until: Instant) -> Event {
        Event::Assigned {
            items: staged_job().assign("worker", 1),
            until,
        }
    }

    #[test]
    fn worker_uses_original_deadline_and_cancels_on_disconnect() {
        let mut runtime = worker();
        let until = deadline();
        runtime.network(assignment(until)).expect("lease");
        let stored = runtime.deadlines.for_node(&runtime.local_node.id).next();
        assert_eq!(stored.expect("flight").until, until, "original deadline");
        runtime
            .network(Event::Offline("leader".into()))
            .expect("connection lost");
        assert!(
            !runtime.local_node.job_active,
            "disconnect cancels the active lease"
        );
        runtime
            .network(assignment(until))
            .expect("post-disconnect batch");
        assert!(runtime.deadlines.is_empty(), "offline assignment ignored");
        assert_eq!(runtime.view.phase, Phase::Idle, "wait for a leader");
    }

    #[test]
    fn queued_assignment_already_expired_preserves_the_previous_batch() {
        let mut runtime = worker();
        runtime.network(assignment(deadline())).expect("lease");
        assert!(runtime.local_node.job_active, "lease started");
        runtime
            .network(assignment(Instant::now()))
            .expect("expired offer");
        assert!(runtime.local_node.busy, "previous work still running");
        assert_eq!(runtime.local_node.inflight, 1, "no expired slot");
    }

    fn no_nonce(work: &Work) -> Outcome {
        Outcome {
            generation: work.generation,
            id: work.id,
            hashes: work.attempts,
            nonce: None,
        }
    }

    #[test]
    fn mixed_and_partial_replies_leave_the_whole_window_intact() {
        let mut job = priced(3, PRICE);
        let first = lease(&mut job);
        let other = job.assign("worker", 2);
        let left = no_nonce(&other[0]);
        let right = no_nonce(&other[1]);
        let verify = |_| panic!("no proof in these answers");
        for invalid in [&[first, right][..], &[left], &[left, left], &[right, left]] {
            assert!(!job.resolve_batch("worker", invalid, verify), "mixed reply");
            assert_eq!(job.leased(), 3, "reject before consuming any item");
        }
        let accepted = job.resolve_batch("worker", &[left, right], verify);
        assert!(accepted, "second completes first");
        assert_eq!(job.leased(), 1, "first batch retained");
        assert!(job.resolve_batch("worker", &[first], verify), "first");
        assert_eq!(job.available(), 3, "one next slice per answer");
    }

    fn reserve_for(runtime: &mut Runtime, ready: &mut Ready, index: usize) -> usize {
        let node = &mut runtime.view.nodes[index];
        let job = runtime.job.as_mut().expect("job");
        let work = ready.take(node, job, runtime.deadlines.queued(&node.id));
        let flight = Flight::new(&work, deadline()).expect("nonempty share");
        assert!(runtime.deadlines.reserve(node, flight), "free slot");
        work.len()
    }

    #[test]
    fn both_passes_share_backlog_by_active_rate() {
        let mut runtime = coordinator(remote(32_768.0, 0.0), 98_304.0);
        runtime.job = Some(priced(64, PRICE));
        for slot in 0..2 {
            let mut ready = runtime.ready_pool(slot);
            let fast = reserve_for(&mut runtime, &mut ready, 0);
            let slow = reserve_for(&mut runtime, &mut ready, 1);
            assert_eq!((fast, slow), (24, 8), "three-to-one share in each pass");
        }
        assert_eq!(runtime.job.expect("job").leased(), 64, "backlog dispatched");
        for node in &runtime.view.nodes {
            assert_eq!(node.inflight, 2, "both windows filled");
        }
    }

    #[test]
    fn active_throughput_not_wall_time_controls_batch_cost() {
        let mut peer = remote(1.0, 0.0);
        peer.profile.cpu_hps = 4_096.0;
        let mut runtime = app();
        let mut size = |rate| {
            peer.active_rate = rate;
            runtime.online(peer.clone());
            runtime
                .ready_pool(0)
                .take(&peer, &mut priced(64, PRICE), 0.0)
                .len()
        };
        assert_eq!(size(0.0), 4, "cold start uses calibration");
        assert_eq!(size(8_388_608.0), 8, "busy rate beats idle wall time");
        assert_eq!(size(2_097_152.0), 2, "a slowdown shrinks the next portion");
    }

    #[test]
    fn local_prefetch_stops_at_two_unanswered_portions() {
        let mut runtime = app();
        runtime.view.phase = Phase::Running;
        runtime.local_node.capacity = 1;
        runtime.local_node.profile.threads = 1;
        runtime.advertise();
        runtime.job = Some(priced(3, Challenge { kib: 64, ..PRICE }));
        runtime.distribute();
        runtime.distribute();
        let job = runtime.job.as_ref().expect("active job");
        assert_eq!(job.leased(), 2, "submit the reserve before the first reply");
        assert_eq!(job.available(), 1, "never consume a third slice");
        assert_eq!(runtime.local_node.inflight, 2, "both slots visible");
        runtime.cancel_leases();
        assert_eq!(
            runtime.job.expect("job").available(),
            3,
            "both returned on stop"
        );
    }

    #[tokio::test]
    async fn expired_reserve_does_not_consume_a_live_reply() {
        let peer = remote(2_000.0, 2.0);
        let (mut runtime, first) = active_peer(&peer, 2);
        let expired = assign_peer(&mut runtime, Instant::now());
        runtime.expire();
        runtime.receive_results(Some(&peer.id), &[expired]);
        let stored = runtime.view.nodes.last().expect("worker");
        assert_eq!(stored.inflight, 1, "expired reserve reclaimed");
        assert!(stored.busy, "first assignment still active");
        runtime.receive_results(Some(&peer.id), &[first]);
        assert!(runtime.deadlines.is_empty(), "first reply consumed");
        assert_eq!(
            runtime.job.expect("job").available(),
            2,
            "reissue plus next slice"
        );
    }

    #[tokio::test]
    async fn declined_first_lease_preserves_later_lease_and_stale_stats_cannot_undo_it() {
        let peer = remote(2_000.0, 2.0);
        let (mut runtime, first) = active_peer(&peer, 2);
        let second = assign_peer(&mut runtime, deadline());
        runtime.network(declined(first)).expect("first declined");
        runtime.stats(peer.clone());
        runtime.network(declined(first)).expect("stale decline");
        assert_eq!(runtime.ready_pool(1).workers, 1, "exactly one free slot");
        let stored = runtime.view.nodes.last().expect("worker");
        assert_eq!(stored.inflight, 1, "reported idle cannot erase lease");
        runtime.receive_results(Some(&peer.id), &[second]);
        assert!(runtime.deadlines.is_empty(), "sibling can still complete");
        let job = runtime.job.expect("job");
        assert_eq!(job.available(), 2, "one retry, one next slice");
        assert_eq!(job.leased(), 0, "no stranded work");
    }

    #[tokio::test]
    async fn offline_reclaims_both_slots_and_late_answers_do_not_touch_a_new_session() {
        let peer = remote(1_024.0, 1.0);
        let (mut runtime, first) = active_peer(&peer, 2);
        let second = assign_peer(&mut runtime, deadline());
        runtime.offline(&peer.id);
        assert!(runtime.deadlines.is_empty(), "both slots released");
        runtime.online(peer.clone());
        let replacement = assign_peer(&mut runtime, deadline());
        for stale in [first, second] {
            runtime.receive_results(Some(&peer.id), &[stale]);
        }
        assert_eq!(runtime.ready_pool(1).workers, 1, "new lease kept");
        runtime.receive_results(Some(&peer.id), &[replacement]);
        assert_eq!(
            runtime.job.expect("job").available(),
            2,
            "no lost assignments"
        );
    }

    #[test]
    fn a_new_match_does_not_take_the_idle_peers_share() {
        let mut runtime = coordinator(remote(10_000.0, 0.0), 10_000.0);
        let mut job = priced(3, PRICE);
        job.observe(pixel(0));
        assert_eq!(job.available(), 2, "count only work that can be assigned");
        runtime.job = Some(job);
        let mut first = runtime.ready_pool(0);
        let priced_job = runtime.job.as_mut().expect("priced job");
        for node in &runtime.view.nodes {
            let batch = first.take(node, priced_job, 0.0);
            assert_eq!(batch.len(), 1, "each free node gets one real target");
            assert_ne!(batch[0].pixel, pixel(0), "no work for a matching pixel");
        }
        assert_eq!(priced_job.leased(), 2, "no speculative charges");
    }

    #[tokio::test]
    async fn idle_peer_precedes_a_reserve_even_if_the_busy_worker_has_priority() {
        let peer = remote(50_000.0, 0.0);
        let (mut runtime, _) = active_peer(&peer, 2);
        runtime.local_node.capacity = 1;
        runtime.local_node.profile.threads = 1;
        runtime.advertise();
        runtime.next_node = 1;
        runtime.distribute();
        let stored = runtime.view.nodes.last().expect("worker");
        assert_eq!(stored.inflight, 1, "no second offer to the busy peer");
        assert!(
            stored.capacity > 0,
            "no offer attempted on the disconnected link"
        );
        assert_eq!(runtime.local_node.inflight, 1, "free node has priority");
        assert_eq!(runtime.job.expect("job").leased(), 2, "no spurious reissue");
    }

    fn submit(runtime: &mut Runtime, work: Work) -> BatchKey {
        let key = BatchKey::from(&work);
        runtime.receive_work(vec![work], deadline());
        key
    }

    #[test]
    fn worker_expiry_is_idempotent_and_cancel_clears_both_slots() {
        let mut runtime = worker();
        let mut job = priced(3, Challenge { kib: 64, ..PRICE });
        let batch = job.assign("worker", 3);
        let first = submit(&mut runtime, batch[0]);
        let second = submit(&mut runtime, batch[1]);
        assert_eq!(runtime.local_node.inflight, 2, "two assignments accepted");
        runtime.network(Event::Expired(first)).expect("expiry");
        assert_eq!(runtime.local_node.inflight, 1, "one remaining");
        let _ = submit(&mut runtime, batch[2]);
        runtime
            .network(Event::Expired(first))
            .expect("stale expiry");
        let sibling = runtime.deadlines.get(&runtime.local_node.id, second);
        assert!(sibling.is_some(), "sibling kept");
        assert_eq!(runtime.local_node.inflight, 2, "replacement kept");
        runtime.receive_work(Vec::new(), Instant::now());
        assert!(!runtime.local_node.busy, "cancel stops both");
        assert!(!runtime.local_node.job_active, "explicit cancellation");
        assert!(runtime.deadlines.is_empty(), "empty after cancel");
    }

    async fn completion(runtime: &mut Runtime) -> Completion {
        timeout(Duration::from_secs(3), runtime.executor.events.recv())
            .await
            .expect("completion within deadline")
            .expect("compute thread alive")
    }

    async fn next_computation(runtime: &mut Runtime) -> BatchKey {
        let event = completion(runtime).await;
        let Completion::Computed { key, batch, run } = event else {
            panic!("expected computation");
        };
        assert!(runtime.executor.finish(&key), "active completion");
        match run {
            Ok(execution) => runtime.return_batch(batch, execution),
            Err(error) => runtime.reject_batch(batch, &error),
        }
        batch
    }

    #[tokio::test]
    async fn compute_error_does_not_cancel_the_prefetched_batch() {
        let mut runtime = worker();
        let mut pair = priced(2, Challenge { kib: 64, ..PRICE }).assign("worker", 2);
        pair[0].start = u64::MAX;
        let bad = submit(&mut runtime, pair[0]);
        let good = submit(&mut runtime, pair[1]);
        assert_eq!(next_computation(&mut runtime).await, bad, "first failed");
        assert_eq!(runtime.view.errors, 1, "failure reported");
        assert!(runtime.local_node.busy, "sibling active");
        assert_eq!(runtime.local_node.inflight, 1, "only one failed");
        let sibling = next_computation(&mut runtime).await;
        assert_eq!(sibling, good, "sibling returned");
        assert_eq!(runtime.view.errors, 1, "second did not fail");
        assert!(!runtime.local_node.busy, "worker available");
        assert_eq!(runtime.view.phase, Phase::Running, "waiting");
    }

    #[test]
    fn worker_stats_update_waiting_state_but_never_cancel_active_assignments() {
        let mut runtime = worker();
        let mut leader = runtime.view.nodes.last().expect("leader").clone();
        leader.job_active = true;
        runtime.stats(leader.clone());
        assert_eq!(runtime.view.phase, Phase::Running, "waiting for prices");
        leader.job_active = false;
        runtime.stats(leader.clone());
        assert_eq!(runtime.view.phase, Phase::Idle, "job finished");
        runtime
            .network(assignment(deadline()))
            .expect("renewed job");
        runtime.stats(leader);
        assert!(runtime.local_node.job_active, "stale stats ignored");
        assert_eq!(runtime.local_node.inflight, 1, "lease remains valid");
    }

    #[test]
    fn old_coordinator_offline_does_not_revoke_new_session() {
        let mut runtime = worker();
        runtime
            .network(assignment(deadline()))
            .expect("first leader");
        let leader = Node {
            id: "new".into(),
            ..Node::default()
        };
        runtime.network(Event::Online(leader)).expect("replacement");
        assert_eq!(runtime.local_node.inflight, 0, "previous session ended");
        runtime.network(assignment(deadline())).expect("new job");
        runtime.offline("leader");
        assert_eq!(runtime.local_node.inflight, 1, "not the previous session");
        runtime.offline("new");
        assert!(!runtime.local_node.busy, "lost the active coordinator");
    }

    #[test]
    fn reserve_does_not_charge_a_slice_that_cannot_finish_behind_previous_work() {
        let peer = remote(256.0, 0.0);
        let mut runtime = app();
        runtime.online(peer.clone());
        let mut job = priced(1, PRICE);
        let mut pool = runtime.ready_pool(0);
        let batch = pool.take(&peer, &mut job, 3_100_000.0);
        assert!(batch.is_empty(), "one second slice will miss the deadline");
        assert_eq!(job.available(), 1, "available to an idle worker");
        assert!(job.changes().is_empty(), "no speculative charge");
    }

    #[test]
    fn reserve_coalescing_is_bounded_and_flushes_the_tail() {
        let mut flights = Flights::default();
        let now = Instant::now();
        assert!(flights.collecting(now, 1, 1), "wait for outstanding quotes");
        let later = now
            .checked_add(Duration::from_millis(8))
            .expect("short wait");
        assert!(!flights.collecting(later, 1, 1), "bounded wait");
        assert!(flights.collecting(later, 1, 1), "another burst");
        assert!(!flights.collecting(later, 1, 0), "no more prices");
        assert!(!flights.collecting(later, 20, 2), "backlog is sufficient");
    }

    #[test]
    fn reserve_budget_accounts_for_the_earlier_lease() {
        let peer = remote(1_024.0, 2_000.0);
        let mut runtime = app();
        runtime.online(peer.clone());
        let size = |units| {
            runtime
                .ready_pool(0)
                .take(&peer, &mut priced(64, PRICE), units)
                .len()
        };
        assert_eq!(size(0.0), 20, "five seconds after allowing for RTT");
        assert_eq!(size(5_242_880.0), 10, "five seconds of prior work queued");
    }

    #[test]
    fn late_reply_after_reconnect_does_not_release_new_batch() {
        let mut job = staged_job();
        let late = lease(&mut job);
        job.revoke("worker");
        let current = lease(&mut job);
        let verify = |_| panic!("no proof in either batch");
        let rejected = !job.resolve_batch("worker", &[late], verify);
        assert!(rejected, "stale batch must not close the current deadline");
        let accepted = job.resolve_batch("worker", &[current], verify);
        assert!(accepted, "current batch can finish without a nonce");
        assert_eq!(job.available(), 1, "next nonce range scheduled once");
    }
}
