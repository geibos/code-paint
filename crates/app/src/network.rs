mod demand;
mod flights;

use crate::runtime::Runtime;
use anyhow::{Error, Result};
use cluster::{Event, Link};
use compute::Execution;
pub(crate) use demand::bandwidth;
use engine::Job;
use flights::Flight;
pub(crate) use flights::Flights;
use model::{BatchKey, Node, Outcome, Phase, RttHistory, WINDOW, Work};
use std::time::{Duration, Instant};

const LEASE: Duration = Duration::from_secs(12);
const MAX_PEERS: usize = 64;
const RTT_SAMPLES: usize = 60;
// Keep the LAN v3 receive limit independent of the scheduler's smaller takes.
pub(crate) const MAX_BATCH: u32 = 64;
pub(crate) const PORTION: usize = 16;

fn allocate(node: &Node, job: &mut Job, share: usize, committed: f64) -> Vec<Work> {
    let Some(units) = demand::budget(node, job, committed) else {
        return Vec::new();
    };
    let capacity = usize::try_from(node.capacity).unwrap_or_default();
    job.assign_within(&node.id, share.min(capacity).min(PORTION), units)
}

struct Ready {
    slot: usize,
    workers: usize,
    first: Option<usize>,
}

impl Ready {
    fn cursor(&mut self, index: usize) -> usize {
        let next = index.saturating_add(1);
        let after_first = *self.first.get_or_insert(next);
        // Rotate the extra share even when everyone got a batch.
        if self.workers == 0 { after_first } else { next }
    }

    // Divide scarce points among workers at the same depth. A short take
    // leaves more for the next worker, without waiting for another price.
    const fn share(&mut self, available: usize) -> usize {
        let share = available.div_ceil(self.workers);
        self.workers = self.workers.saturating_sub(1);
        share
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
            Event::Notice(message) => self.event(message),
            Event::Conflict(true) if !self.conflict => self.stop_for_conflict()?,
            Event::Conflict(false) => self.resolve_conflict(),
            Event::Conflict(true) => (),
            Event::Online(node) => self.online(node),
            Event::Stats(node) => self.stats(node),
            Event::Heartbeat { node, rtt } => self.heartbeat(node, rtt),
            Event::Pull { node, slots } => self.accept_request(&node, slots),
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
            } => self.failed_offer(&node, BatchKey { generation, first }, Job::revoke_batch),
            Event::Undelivered { node, batch } => self.failed_offer(&node, batch, Job::undelivered),
            Event::Results {
                node,
                items: answers,
            } => self.receive_results(Some(&node), &answers),
        }
        Ok(())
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
        self.refresh_demand();
    }

    fn online(&mut self, mut peer: Node) {
        if peer.id == self.local_node.id {
            return;
        }
        self.deadlines.disconnect(&peer.id, self.job.as_mut());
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
        let message = format!("Node {} connected · {}", peer.id, peer.name);
        let nodes = &mut self.view.nodes;
        if let Some(stored) = nodes.iter_mut().find(|node| node.id == peer.id) {
            *stored = peer;
        } else if nodes.len() <= MAX_PEERS {
            nodes.push(peer);
        } else if let Some(slot) = nodes.iter_mut().find(|node| !node.connected) {
            let _ = self.view.rtt_history.remove(&slot.id);
            *slot = peer;
        } else {
            return;
        }
        self.event(message);
        self.advertise();
    }

    fn heartbeat(&mut self, identity: String, rtt: Duration) {
        let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) else {
            return;
        };
        if !peer.connected || identity == self.local_node.id {
            return;
        }
        let millis = rtt.as_secs_f64() * 1_000.0;
        peer.rtt_ms = millis;
        let history = self
            .view
            .rtt_history
            .entry(identity)
            .or_insert_with(|| RttHistory::with_capacity(RTT_SAMPLES));
        record_rtt(history, Some(millis));
        if self.view.phase == Phase::Running {
            self.metrics.lan(millis);
        }
    }

    fn stats(&mut self, mut peer: Node) {
        let Some(stored) = self.view.nodes.iter_mut().find(|node| node.id == peer.id) else {
            return;
        };
        if !stored.connected || peer.id == self.local_node.id {
            return;
        }
        peer.connected = true;
        if self.view.coordinator {
            // Statistics can lag both assignment and completion by a heartbeat.
            if peer.capacity == 0 {
                self.deadlines.withdraw(&peer.id);
            }
            self.deadlines.refresh(&mut peer);
        }
        *stored = peer;
        self.follow_coordinator();
    }

    pub(crate) fn follow_coordinator(&mut self) {
        if self.view.coordinator {
            return;
        }
        if !self.deadlines.is_empty() || !self.ready_for_work() {
            self.refresh_demand();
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
            self.deadlines.renew();
        }
        self.refresh_demand();
    }

    fn replace_coordinator(&mut self) {
        self.cancel_leases();
        // A worker has at most one live coordinator.
        if let Some(peer) = self
            .view
            .nodes
            .iter_mut()
            .find(|node| node.id != self.local_node.id && node.connected)
        {
            let history = self.view.rtt_history.get_mut(&peer.id);
            let message = mark_offline(peer, history);
            self.event(message);
        }
    }

    fn offline(&mut self, identity: &str) {
        let Some(peer) = self.view.nodes.iter_mut().find(|node| node.id == identity) else {
            return;
        };
        if !peer.connected || identity == self.local_node.id {
            return;
        }
        let message = mark_offline(peer, self.view.rtt_history.get_mut(identity));
        if self.view.coordinator {
            self.deadlines.disconnect(identity, self.job.as_mut());
        } else {
            self.cancel_leases();
        }
        self.event(message);
    }

    fn ready_for_work(&self) -> bool {
        if self.blocked() || self.executor.calibrating() || self.local_node.capacity == 0 {
            return false;
        }
        if self.view.coordinator {
            return self.view.phase == Phase::Running && self.job.is_some();
        }
        matches!(self.view.phase, Phase::Idle | Phase::Running)
            && self
                .view
                .nodes
                .iter()
                .any(|peer| peer.connected && peer.id != self.local_node.id)
    }

    fn accept_request(&mut self, identity: &str, slots: u32) {
        if identity == self.local_node.id || !self.can_issue() {
            return;
        }
        let Some(job) = &self.job else { return };
        let connected = self
            .view
            .nodes
            .iter()
            .any(|peer| peer.id == identity && peer.connected);
        if connected {
            self.deadlines.request(identity, slots, job.generation());
        }
    }

    fn desired_depth(&self) -> u32 {
        if self.ready_for_work() {
            u32::try_from(WINDOW).unwrap_or_default()
        } else {
            0
        }
    }

    pub(crate) fn refresh_demand(&mut self) {
        self.local_node.reserve_ms = self
            .deadlines
            .reserve_ms(&self.local_node, |key| self.executor.processed_units(key));
        let depth = self.desired_depth();
        let active = self.local_node.inflight;
        let now = Instant::now();
        if !self.deadlines.request_due(depth, active, now) {
            return;
        }
        if self.view.coordinator
            && let Some(job) = &self.job
        {
            self.deadlines
                .request(&self.local_node.id, depth, job.generation());
        }
        if self.view.coordinator || self.link.as_ref().is_some_and(|link| link.pull(depth)) {
            self.deadlines.request_sent(depth, now);
        }
    }

    fn receive_work(&mut self, batch: Vec<Work>, until: Instant) {
        if self.view.coordinator {
            return;
        }
        let Some(flight) = Flight::new(&batch, until) else {
            self.cancel_leases();
            return;
        };
        if until <= Instant::now()
            || self
                .deadlines
                .get(&self.local_node.id, flight.key)
                .is_some()
        {
            return;
        }
        self.accept_batch(flight, batch);
    }

    fn accept_batch(&mut self, flight: Flight, batch: Vec<Work>) {
        let capacity = usize::try_from(self.local_node.capacity.min(MAX_BATCH)).unwrap_or_default();
        if !self.ready_for_work() || batch.len() > capacity || !self.launch(flight, batch) {
            self.decline_local(flight.key);
            self.deadlines.renew();
        } else {
            self.local_node.job_active = true;
            self.worker_phase();
        }
        self.refresh_demand();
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
            let _ = self.deadlines.complete(identity, flight.key, answers);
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
        self.refill();
    }

    fn refill(&mut self) {
        // Queue the result/decline first. Its replacement needs a fresh
        // absolute request even though our desired depth is still WINDOW.
        self.deadlines.renew();
        self.refresh_demand();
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
        let valid = self.deadlines.complete(&self.local_node.id, key, &answers);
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
        self.refill();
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
        self.executor.cancel();
        if !self.view.coordinator
            && let Some(link) = &self.link
        {
            let _ = link.pull(0);
        }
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
            self.refill();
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
                self.refill();
            } else {
                self.deadlines.withdraw(&identity);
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
            && self
                .job
                .as_ref()
                .is_some_and(|job| self.deadlines.requested(&node.id, slot, job.generation()))
    }

    fn can_issue(&self) -> bool {
        self.view.coordinator && self.view.phase == Phase::Running && !self.blocked()
    }

    pub(crate) fn idle_executor(&self) -> bool {
        self.view.nodes.iter().any(|node| {
            node.connected
                && node.capacity > 0
                && self.deadlines.for_node(&node.id).next().is_none()
                && (node.id != self.local_node.id || !self.executor.busy())
        })
    }

    pub(crate) fn has_work_demand(&self) -> bool {
        self.can_issue()
            && self.view.nodes.iter().any(|node| {
                let active = self.deadlines.for_node(&node.id).count();
                self.eligible(node, active)
            })
    }

    fn ready_pool(&self, slot: usize) -> Ready {
        let workers = self
            .view
            .nodes
            .iter()
            .filter(|node| self.eligible(node, slot))
            .count();
        Ready {
            slot,
            workers,
            first: None,
        }
    }

    fn dispatch_room(&self) -> usize {
        let Some(job) = &self.job else { return 0 };
        self.pipeline
            .as_ref()
            .map_or_else(|| job.available(), |pipe| pipe.dispatch_room(job))
    }

    fn compute_blocked(&self) -> bool {
        !self.view.synced
            && self
                .pipeline
                .as_ref()
                .is_some_and(|pipe| !pipe.can_compute())
    }

    pub(crate) fn distribute(&mut self) {
        if !self.can_issue() || self.compute_blocked() {
            return;
        }
        self.refresh_demand();
        let start = self.next_node.min(self.view.nodes.len());
        // Serve idle executors first, then fill one more slot per round.
        for slot in 0..WINDOW {
            if self.job.as_ref().is_none_or(|job| job.available() == 0) {
                break;
            }
            let mut ready = self.ready_pool(slot);
            self.serve(start, &mut ready);
        }
    }

    fn serve(&mut self, start: usize, remaining: &mut Ready) {
        for index in (start..self.view.nodes.len()).chain(0..start) {
            if remaining.workers == 0 {
                break;
            }
            let Some(node) = self.view.nodes.get(index) else {
                break;
            };
            if !self.eligible(node, remaining.slot) {
                continue;
            }
            let room = self.dispatch_room();
            if room == 0 {
                break;
            }
            let limit = remaining.share(room);
            if self.offer_batch(index, limit).is_some() {
                self.next_node = remaining.cursor(index);
            }
        }
    }

    fn offer_batch(&mut self, index: usize, limit: usize) -> Option<()> {
        let node = self.view.nodes.get(index)?;
        let local = node.id == self.local_node.id;
        let committed = self.deadlines.committed(&node.id);
        let until = Instant::now().checked_add(LEASE)?;
        let batch = allocate(node, self.job.as_mut()?, limit, committed);
        let flight = Flight::new(&batch, until)?;
        if local {
            self.assign_local(flight, batch);
        } else {
            self.assign_remote(index, flight, batch);
        }
        Some(())
    }

    fn assign_local(&mut self, flight: Flight, batch: Vec<Work>) {
        if !self.launch(flight, batch)
            && let Some(active) = &mut self.job
        {
            active.undelivered(&self.local_node.id, flight.key);
            self.deadlines.withdraw(&self.local_node.id);
        }
        self.refresh_demand();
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
            self.deadlines.withdraw(&peer.id);
            if let Some(job) = &mut self.job {
                job.undelivered(&peer.id, flight.key);
            }
        }
    }

    fn failed_offer(
        &mut self,
        identity: &str,
        key: BatchKey,
        release: impl FnOnce(&mut Job, &str, BatchKey),
    ) {
        if !self.view.coordinator
            || identity == self.local_node.id
            || self.deadlines.remove(identity, key).is_none()
        {
            return;
        }
        if let Some(job) = &mut self.job {
            release(job, identity, key);
        }
        self.deadlines.withdraw(identity);
        self.refresh_peer(Some(identity));
    }
}

fn record_rtt(history: &mut RttHistory, sample: Option<f64>) {
    if history.len() == RTT_SAMPLES {
        let _ = history.pop_front();
    }
    history.push_back(sample);
}

fn mark_offline(node: &mut Node, history: Option<&mut RttHistory>) -> String {
    node.connected = false;
    node.busy = false;
    node.inflight = 0;
    node.reserve_ms = 0;
    node.job_active = false;
    node.cpu_hps = 0.0;
    node.gpu_hps = 0.0;
    node.active_rate = 0.0;
    node.utilization = 0.0;
    if let Some(series) = history
        && matches!(series.back(), Some(Some(_)))
    {
        record_rtt(series, None);
    }
    format!("Node {} offline · {}", node.id, node.name)
}

#[cfg(test)]
mod tests;
