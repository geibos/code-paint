use crate::runtime::Runtime;
use anyhow::Result;
use cluster::{Command, Event, Link};
use compute::Execution;
use engine::{Job, Solution};
use model::{Node, Outcome, Phase, Work};
use std::time::{Duration, Instant};

const LEASE: Duration = Duration::from_secs(12);
const MAX_PEERS: usize = 64;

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
        self.local_node.capacity = u32::try_from(profile.threads.min(32))?;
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
    }

    pub(crate) fn cancel_leases(&mut self) {
        self.executor.cancel();
        self.remote_active = false;
        if let Some(job) = &mut self.job {
            for identity in self.deadlines.keys() {
                job.revoke(identity);
            }
        }
        self.deadlines.clear();
        if self.view.coordinator {
            if !self.send(Command::Cancel) {
                self.log("LAN busy, remote leases will expire");
            }
            return;
        }
        if self.view.phase == Phase::Running {
            self.view.phase = Phase::Idle;
            "Waiting for coordinator".clone_into(&mut self.view.status);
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
                !node.busy
            }
    }

    fn can_issue(&self) -> bool {
        self.view.coordinator
            && self.view.phase == Phase::Running
            && !self.conflict
            && !self.link_blocked()
    }

    fn ready_count(&self) -> usize {
        self.view
            .nodes
            .iter()
            .filter(|peer| self.eligible(peer))
            .count()
    }

    pub(crate) fn distribute(&mut self) {
        if !self.can_issue() {
            return;
        }
        let count = self.view.nodes.len();
        let start = self.next_node.min(count);
        let mut remaining = self.ready_count();
        let mut first = None;
        for index in (start..count).chain(0..start) {
            if remaining == 0 || self.job.as_ref().is_none_or(|job| job.available() == 0) {
                break;
            }
            if !self.offer_batch(index, remaining) {
                continue;
            }
            remaining = remaining.saturating_sub(1);
            let next = index.saturating_add(1);
            let after_first = *first.get_or_insert(next);
            // Rotate the extra share even when everyone got a batch.
            self.next_node = if remaining == 0 { after_first } else { next };
        }
    }

    fn offer_batch(&mut self, index: usize, remaining: usize) -> bool {
        let Some(node) = self.view.nodes.get(index) else {
            return false;
        };
        if !self.eligible(node) {
            return false;
        }
        let (Some(job), Some(until)) = (&mut self.job, Instant::now().checked_add(LEASE)) else {
            return false;
        };
        let capacity = usize::try_from(node.capacity.min(64)).unwrap_or_default();
        let batch = job.assign(&node.id, capacity.min(job.available().div_ceil(remaining)));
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

    fn restored() -> Job {
        let saved = Checkpoint {
            board_size: (1, 1),
            pixels: vec![Pixel::default()],
            ..Checkpoint::default()
        };
        let board = Board {
            width: 1,
            height: 1,
            rgb: vec![[1; 3]],
            heat: None,
        };
        Job::restore(saved, vec![Mark::Open], &board).expect("single open target")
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
        let mut job = restored();
        let target = job.fetch(1).pop().expect("unpriced target");
        job.offer(
            target,
            Challenge {
                epoch: [0; 16],
                bits: 8,
                kib: 64,
            },
        );
        job
    }

    fn declined(reply: Outcome) -> Event {
        Event::Declined {
            node: "worker".into(),
            generation: reply.generation,
            id: reply.id,
        }
    }

    #[test]
    fn queue_rejection_waits_for_a_fresh_advertisement() {
        let mut runtime = app();
        let peer = Node {
            id: "worker".into(),
            capacity: 1,
            ..Node::default()
        };
        runtime
            .network(Event::Online(peer.clone()))
            .expect("connected");
        runtime.view.phase = Phase::Running;
        runtime.job = Some(staged_job());
        runtime.distribute();
        assert_eq!(runtime.ready_count(), 0, "do not retry on every tick");
        runtime
            .network(Event::Stats(peer))
            .expect("next advertisement");
        assert_eq!(runtime.ready_count(), 1, "peer ready to retry");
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
