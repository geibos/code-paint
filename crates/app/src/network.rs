use crate::runtime::{Runtime, capacity};
use anyhow::Result;
use cluster::{Command, Event, Link};
use compute::Execution;
use engine::{Job, Solution};
use model::{Node, Outcome, Phase, Work};
use num_traits::ToPrimitive as _;
use std::time::{Duration, Instant};

const LEASE: Duration = Duration::from_secs(12);
const MAX_PEERS: usize = 64;
const TARGET_SECONDS: f64 = 0.25;
const CALIBRATION_KIB: f64 = 1_024.0;

fn calibrated_bandwidth(node: &Node) -> f64 {
    (node.profile.cpu_hps + node.profile.gpu_hps) * CALIBRATION_KIB
}

fn weight(node: &Node, kib: u32) -> f64 {
    // Compare KiB × attempts/s. The live sample can span different prices and
    // time waiting for Canvas, so it affects relative shares, not lease limits.
    let measured = (node.cpu_hps + node.gpu_hps) * f64::from(kib);
    let calibrated = calibrated_bandwidth(node);
    let bandwidth = if measured > 0.0 && calibrated > 0.0 {
        measured.midpoint(calibrated)
    } else {
        measured.max(calibrated)
    };
    bandwidth / (1.0 + node.rtt_ms / 1_000.0 / TARGET_SECONDS)
}

fn budget(node: &Node) -> u64 {
    // With a backlog, amortize the round trip but reserve half the remaining
    // lease for variance in throughput and queueing on either end.
    let latency = node.rtt_ms / 1_000.0;
    let target = latency.mul_add(4.0, TARGET_SECONDS);
    let seconds = target.min((LEASE.as_secs_f64() - latency) * 0.5);
    (calibrated_bandwidth(node) * seconds)
        .to_u64()
        .unwrap_or_default()
}

#[derive(Default)]
struct Ready {
    kib: u32,
    workers: usize,
    weight: f64,
    first: Option<usize>,
}

impl Ready {
    fn cursor(&mut self, index: usize) -> usize {
        let next = index.saturating_add(1);
        let after_first = *self.first.get_or_insert(next);
        // Rotate the extra share even when everyone got a batch.
        if self.workers == 0 { after_first } else { next }
    }

    fn take(&mut self, node: &Node, job: &mut Job) -> Vec<Work> {
        let available = job.available();
        let speed = weight(node, self.kib);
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
        let capacity = usize::try_from(node.capacity.min(64)).unwrap_or_default();
        let limit = share.min(available.saturating_sub(self.workers)).max(1);
        job.assign_within(&node.id, capacity.min(limit), budget(node))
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
            Event::Declined {
                node,
                generation,
                id: lease_id,
            } => self.declined(&node, generation, lease_id),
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
        self.release(&peer.id);
        if !self.view.coordinator {
            self.cancel_leases();
        }
        self.log(format!("{} connected", peer.name));
        peer.connected = true;
        if self.view.coordinator {
            peer.busy = false;
        }
        self.register(peer);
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
            peer.busy = self.deadlines.contains_key(&peer.id);
        }
        *stored = peer;
    }

    fn offline(&mut self, identity: &str) {
        self.release(identity);
        if let Some(node) = self.view.nodes.iter_mut().find(|node| node.id == identity) {
            node.connected = false;
            node.busy = false;
            node.cpu_hps = 0.0;
            node.gpu_hps = 0.0;
        }
        if !self.view.coordinator {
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
        if batch.is_empty() || until <= Instant::now() {
            self.cancel_leases();
            return;
        }
        if !self.ready_for_work() {
            return;
        }
        self.remote_active = true;
        self.view.phase = Phase::Running;
        "Computing for coordinator".clone_into(&mut self.view.status);
        self.launch(batch, until);
        self.advertise();
    }

    fn launch(&mut self, batch: Vec<Work>, until: Instant) {
        let _ = self.deadlines.insert(self.local_node.id.clone(), until);
        self.local_node.busy = true;
        self.executor
            .dispatch(&self.local_node.profile, batch, until);
    }

    fn receive_results(&mut self, remote: Option<&str>, answers: &[Outcome]) {
        if !self.can_issue() {
            return;
        }
        let identity = remote.unwrap_or(&self.local_node.id);
        let Some(until) = self.deadlines.get(identity) else {
            return;
        };
        let (Some(job), Some(pipe)) = (&mut self.job, &mut self.pipeline) else {
            return;
        };
        if *until > Instant::now()
            && !resolve_batch(job, identity, answers, |candidate| pipe.verify(candidate))
        {
            return;
        }
        let _ = self.deadlines.remove(identity);
        job.revoke(identity);
        if let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) {
            peer.busy = false;
        }
    }

    pub(crate) fn return_batch(&mut self, execution: Execution) -> Result<()> {
        self.meter
            .record(execution.cpu_hashes, execution.gpu_hashes);
        if self.view.coordinator {
            self.receive_results(None, &execution.outcomes);
        } else {
            self.return_remote(execution.outcomes);
        }
        if let Some(warning) = execution.warning {
            self.fallback(warning)?;
        }
        self.advertise();
        Ok(())
    }

    fn return_remote(&mut self, answers: Vec<Outcome>) {
        let valid = self
            .deadlines
            .remove(&self.local_node.id)
            .is_some_and(|until| until > Instant::now());
        if !self.remote_active || self.conflict {
            return;
        }
        if valid && !self.link_blocked() && !self.send(Command::Return(answers)) {
            self.log("Coordinator busy, result lease will expire");
        }
        self.remote_active = false;
        self.view.phase = Phase::Idle;
        "Ready · waiting for work".clone_into(&mut self.view.status);
    }

    fn fallback(&mut self, warning: String) -> Result<()> {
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
        self.local_node.capacity = capacity(profile);
        if self.options.threads.is_none() && !self.options.no_gpu {
            self.store.set("profile", profile)?;
        }
        self.status(warning);
        Ok(())
    }

    fn release(&mut self, identity: &str) {
        if self.deadlines.remove(identity).is_some()
            && let Some(job) = &mut self.job
        {
            job.revoke(identity);
        }
        if let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) {
            peer.busy = false;
        }
    }

    pub(crate) fn cancel_leases(&mut self) {
        self.power.release();
        self.executor.cancel();
        self.remote_active = false;
        if let Some(job) = &mut self.job {
            for identity in self.deadlines.keys() {
                job.revoke(identity);
            }
        }
        self.deadlines.clear();
        if self.view.coordinator {
            self.cancel_remote();
            return;
        }
        if self.view.phase == Phase::Running {
            self.view.phase = Phase::Idle;
            "Waiting for coordinator".clone_into(&mut self.view.status);
        }
    }

    fn cancel_remote(&mut self) {
        for peer in &mut self.view.nodes {
            if peer.id != self.local_node.id {
                peer.busy = false;
            }
        }
        if !self.send(Command::Cancel) {
            self.log("LAN busy, remote leases will expire");
        }
    }

    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        while let Some(identity) = self
            .deadlines
            .iter()
            .find_map(|(node, until)| (*until <= now).then(|| node.clone()))
        {
            if identity == self.local_node.id {
                self.executor.cancel();
            }
            self.release(&identity);
            if !self.view.coordinator {
                self.cancel_leases();
            }
            self.log(format!("Lease expired: {identity}"));
        }
    }

    fn eligible(&self, node: &Node) -> bool {
        node.connected
            && node.capacity > 0
            && !self.deadlines.contains_key(&node.id)
            && if node.id == self.local_node.id {
                !self.executor.busy()
            } else {
                !node.busy && node.rtt_ms < LEASE.as_secs_f64() * 1_000.0
            }
    }

    fn can_issue(&self) -> bool {
        self.view.coordinator
            && self.view.phase == Phase::Running
            && !self.conflict
            && !self.link_blocked()
    }

    fn ready_pool(&self) -> Ready {
        let mut ready = Ready {
            kib: self.view.kib,
            ..Ready::default()
        };
        for node in self.view.nodes.iter().filter(|peer| self.eligible(peer)) {
            ready.workers = ready.workers.saturating_add(1);
            ready.weight += weight(node, ready.kib);
        }
        ready
    }

    pub(crate) fn distribute(&mut self) {
        if !self.can_issue() || self.job.as_ref().is_none_or(|job| job.available() == 0) {
            return;
        }
        let count = self.view.nodes.len();
        let start = self.next_node.min(count);
        let mut remaining = self.ready_pool();
        for index in (start..count).chain(0..start) {
            if remaining.workers == 0 || self.job.as_ref().is_none_or(|job| job.available() == 0) {
                break;
            }
            if self.offer_batch(index, &mut remaining) {
                self.next_node = remaining.cursor(index);
            }
        }
    }

    fn offer_batch(&mut self, index: usize, remaining: &mut Ready) -> bool {
        let Some(node) = self.view.nodes.get(index) else {
            return false;
        };
        if !self.eligible(node) {
            return false;
        }
        let (Some(job), Some(until)) = (&mut self.job, Instant::now().checked_add(LEASE)) else {
            return false;
        };
        let batch = remaining.take(node, job);
        if !batch.is_empty() {
            if node.id == self.local_node.id {
                self.launch(batch, until);
            } else {
                self.assign_remote(node.id.clone(), batch, until);
            }
        }
        true
    }

    fn assign_remote(&mut self, identity: String, batch: Vec<Work>, until: Instant) {
        if self
            .link
            .as_ref()
            .is_some_and(|link| link.assign(identity.clone(), batch, until))
        {
            if let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) {
                peer.busy = true;
            }
            let _ = self.deadlines.insert(identity, until);
        } else {
            self.rejected(&identity);
        }
    }

    fn declined(&mut self, identity: &str, generation: u64, lease_id: u64) {
        let rejection = Outcome {
            generation,
            id: lease_id,
            hashes: 0,
            nonce: None,
        };
        if self
            .job
            .as_ref()
            .is_some_and(|job| job.owns(identity, &rejection))
        {
            self.rejected(identity);
        }
    }

    fn rejected(&mut self, identity: &str) {
        let _ = self.deadlines.remove(identity);
        if let Some(job) = &mut self.job {
            job.revoke(identity);
        }
        // A fresh advertisement, not the next scheduling tick, reopens this peer.
        if let Some(peer) = self.view.nodes.iter_mut().find(|peer| peer.id == identity) {
            peer.capacity = 0;
            peer.busy = false;
        }
    }
}

// A nonce-free answer can consume a lease too. Check ownership before resolve
// mutates the job, otherwise a delayed batch could revoke its replacement.
fn resolve_batch(
    job: &mut Job,
    identity: &str,
    answers: &[Outcome],
    mut verify: impl FnMut(Solution),
) -> bool {
    if answers.is_empty() || !answers.iter().all(|answer| job.owns(identity, answer)) {
        return false;
    }
    for &answer in answers {
        if let Some(candidate) = job.resolve(identity, answer) {
            verify(candidate);
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{LEASE, Runtime, resolve_batch};
    use crate::{executor::Completion, paint::Pipeline};
    use canvas::Client;
    use cluster::Event;
    use engine::Job;
    use model::{Board, Challenge, Node, Outcome, Phase, Pixel};
    use std::{path::Path, time::Instant};
    use storage::{Checkpoint, Mark, Store};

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
        Outcome {
            id: work.id,
            generation: work.generation,
            hashes: work.attempts,
            nonce: None,
        }
    }

    fn staged_job() -> Job {
        priced(1, Challenge { kib: 64, ..PRICE })
    }

    fn remote(rate: f64, latency: f64) -> Node {
        Node {
            id: "worker".into(),
            capacity: 64,
            cpu_hps: rate,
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
        runtime.network(Event::Online(peer)).expect("connected");
        runtime.view.phase = Phase::Running;
        runtime
    }

    fn local_share(peer: Node, measured: f64, price: Challenge, count: u16) -> usize {
        let mut runtime = coordinator(peer, measured);
        runtime.view.kib = price.kib;
        let mut ready = runtime.ready_pool();
        ready
            .take(&runtime.local_node, &mut priced(count, price))
            .len()
    }

    #[tokio::test]
    async fn single_pixel_bursts_rotate_even_to_the_slowest_worker() {
        let mut runtime = coordinator(remote(1.0, 0.0), 0.0);
        runtime.job = Some(staged_job());
        runtime.distribute();
        let peer = |app: &Runtime| app.view.nodes.last().expect("peer").capacity;
        assert!(peer(&runtime) > 0, "local node got the first pixel");
        let event = runtime.executor.events.recv().await.expect("computation");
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
                .ready_pool()
                .take(&peer, &mut priced(128, PRICE))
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
        for measured in [1_024.0, 16_384.0] {
            peer.cpu_hps = measured;
            runtime.online(peer.clone());
            let batch = runtime.ready_pool().take(&peer, &mut priced(64, price));
            // At 64 × 1024 KiB/s a 1024-attempt, 64 KiB slice takes one second.
            assert_eq!(batch.len(), 5, "half of the 10 s left after RTT");
        }
    }

    #[test]
    fn equal_throughput_at_different_hash_costs_has_equal_weight() {
        let cheap = Challenge { kib: 64, ..PRICE };
        let peer = remote(524_288.0, 0.0);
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

    fn active_peer(peer: &Node) -> (Runtime, Outcome) {
        let mut runtime = app();
        runtime.online(peer.clone());
        runtime.view.phase = Phase::Running;
        runtime.pipeline = Some(Pipeline::new(Client::dry()));
        let mut job = staged_job();
        let current = lease(&mut job);
        runtime.job = Some(job);
        let _ = runtime.deadlines.insert(peer.id.clone(), deadline());
        (runtime, current)
    }

    #[tokio::test]
    async fn lease_state_wins_over_delayed_statistics() {
        let mut peer = remote(4_096.0, 2.0);
        let (mut runtime, current) = active_peer(&peer);
        runtime.stats(peer.clone());
        assert!(
            runtime.view.nodes.last().expect("worker").busy,
            "active lease"
        );
        runtime.receive_results(Some(&peer.id), &[current]);
        assert_eq!(runtime.ready_pool().workers, 1, "immediate reuse");
        peer.busy = true;
        runtime.stats(peer);
        assert_eq!(runtime.ready_pool().workers, 1, "ignore old busy sample");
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
        assert_eq!(runtime.ready_pool().workers, 1, "link recovered");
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
            runtime.ready_pool().workers,
            0,
            "do not retry on every tick"
        );
        runtime
            .network(Event::Stats(peer))
            .expect("next advertisement");
        assert_eq!(runtime.ready_pool().workers, 1, "peer ready to retry");
        let job = runtime.job.expect("active job");
        assert_eq!(job.available(), 1, "work returned to the queue");
    }

    #[test]
    fn late_decline_cannot_revoke_another_lease() {
        let mut runtime = app();
        let mut job = staged_job();
        let current = lease(&mut job);
        let stale = Outcome {
            id: !current.id,
            ..current
        };
        runtime.job = Some(job);
        let _ = runtime.deadlines.insert("worker".into(), deadline());
        runtime.network(declined(stale)).expect("stale decline");
        assert!(runtime.deadlines.contains_key("worker"), "replacement kept");
        runtime.network(declined(current)).expect("decline");
        assert!(runtime.deadlines.is_empty(), "current lease released");
        let resumed = runtime.job.expect("active job");
        assert_eq!(resumed.available(), 1, "rejected batch ready for reissue");
    }

    fn worker() -> Runtime {
        let mut runtime = app();
        runtime.view.coordinator = false;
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
        let stored = runtime.deadlines.get(&runtime.local_node.id);
        assert_eq!(stored, Some(&until), "queueing cannot extend the lease");
        runtime
            .network(Event::Offline("leader".into()))
            .expect("connection lost");
        assert!(
            !runtime.remote_active,
            "disconnect cancels the active lease"
        );
        runtime
            .network(assignment(until))
            .expect("post-disconnect batch");
        assert!(runtime.deadlines.is_empty(), "offline assignment ignored");
        assert_eq!(runtime.view.phase, Phase::Idle, "wait for a leader");
    }

    #[test]
    fn queued_assignment_already_expired_cancels_the_previous_batch() {
        let mut runtime = worker();
        runtime.network(assignment(deadline())).expect("lease");
        assert!(runtime.remote_active, "lease started");
        runtime
            .network(assignment(Instant::now()))
            .expect("expired lease");
        assert!(
            !runtime.remote_active,
            "expired assignment cancels old work"
        );
        assert!(runtime.deadlines.is_empty(), "deadline not renewed");
    }

    #[test]
    fn late_reply_after_reconnect_does_not_release_new_batch() {
        let mut job = staged_job();
        let late = lease(&mut job);
        job.revoke("worker");
        let current = lease(&mut job);
        let verify = |_| panic!("no proof in either batch");
        let rejected = !resolve_batch(&mut job, "worker", &[late], verify);
        assert!(rejected, "stale batch must not close the current deadline");
        let accepted = resolve_batch(&mut job, "worker", &[current], verify);
        assert!(accepted, "current batch can finish without a nonce");
        assert_eq!(job.available(), 1, "next nonce range scheduled once");
    }
}
