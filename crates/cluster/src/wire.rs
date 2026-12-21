use crate::{
    VERSION,
    protocol::{self, frame::Payload},
};
use anyhow::{Context as _, Result, ensure};
use model::{BatchKey, Challenge, Node, Outcome, Pixel, Profile, WINDOW, Work};
use std::{mem, time::Duration};
use tokio::time::Instant;

pub(crate) fn valid_id(identity: &str) -> bool {
    !identity.is_empty()
        && identity.len() <= 128
        && !identity
            .chars()
            .any(|chr| chr.is_control() || chr.is_whitespace())
}

fn text(label: &str, limit: usize) -> bool {
    label.len() <= limit && !label.chars().any(char::is_control)
}

fn metadata(profile: &Profile) -> bool {
    text(&profile.device, 512)
        && text(&profile.fingerprint, 1024)
        && profile.warning.as_deref().is_none_or(|msg| text(msg, 2048))
}

pub(crate) fn validate(node: &Node) -> Result<()> {
    let profile = &node.profile;
    ensure!(
        valid_id(&node.id) && !node.name.trim().is_empty() && text(&node.name, 256),
        "invalid LAN identity"
    );
    ensure!(
        profile.threads <= 256 && node.capacity <= 4096,
        "invalid compute capacity"
    );
    ensure!(metadata(profile), "invalid profile text");
    validate_measurements(node)
}

fn validate_measurements(node: &Node) -> Result<()> {
    let profile = &node.profile;
    ensure!(
        usize::try_from(node.inflight)? <= WINDOW && (0.0..=1.0).contains(&node.utilization),
        "invalid compute window"
    );
    let speeds = [
        node.cpu_hps,
        node.gpu_hps,
        profile.cpu_hps,
        profile.gpu_hps,
        node.active_rate,
    ];
    ensure!(
        speeds
            .into_iter()
            .all(|speed| (0.0..=1.0e15).contains(&speed)),
        "invalid speed"
    );
    Ok(())
}

pub(crate) fn peer(node: &Node) -> protocol::Peer {
    let profile = &node.profile;
    protocol::Peer {
        id: node.id.clone(),
        name: node.name.clone(),
        threads: u32::try_from(profile.threads).unwrap_or(u32::MAX),
        gpu: profile.gpu,
        calibrated_cpu: profile.cpu_hps,
        calibrated_gpu: profile.gpu_hps,
        device: profile.device.clone(),
        fingerprint: profile.fingerprint.clone(),
        warning: profile.warning.clone(),
        cpu_hps: node.cpu_hps,
        gpu_hps: node.gpu_hps,
        busy: node.busy,
        capacity: node.capacity,
        utilization: node.utilization,
        active_rate: node.active_rate,
        inflight: node.inflight,
        job_active: node.job_active,
    }
}

fn decode_profile(remote: &mut protocol::Peer) -> Result<Profile> {
    Ok(Profile {
        threads: remote.threads.try_into()?,
        gpu: remote.gpu,
        cpu_hps: remote.calibrated_cpu,
        gpu_hps: remote.calibrated_gpu,
        device: mem::take(&mut remote.device),
        fingerprint: mem::take(&mut remote.fingerprint),
        warning: remote.warning.take(),
    })
}

fn decode_peer(mut remote: protocol::Peer) -> Result<Node> {
    let profile = decode_profile(&mut remote)?;
    Ok(Node {
        id: remote.id,
        name: remote.name,
        connected: true,
        busy: remote.busy,
        capacity: remote.capacity,
        utilization: remote.utilization,
        active_rate: remote.active_rate,
        inflight: remote.inflight,
        job_active: remote.job_active,
        cpu_hps: remote.cpu_hps,
        gpu_hps: remote.gpu_hps,
        rtt_ms: 0.0,
        profile,
    })
}

pub(crate) fn node(remote: protocol::Peer) -> Result<Node> {
    let node = decode_peer(remote)?;
    validate(&node)?;
    Ok(node)
}

pub(crate) fn frame(session: &str, payload: Payload) -> protocol::Frame {
    protocol::Frame {
        version: VERSION,
        session: session.into(),
        payload: Some(payload),
    }
}

pub(crate) fn hello(local: &Node) -> protocol::Frame {
    frame("", Payload::Hello(peer(local)))
}

pub(crate) fn payload(message: protocol::Frame, session: &str) -> Result<Payload> {
    ensure!(
        message.version == VERSION && message.session == session,
        "invalid version or session"
    );
    message.payload.context("missing payload")
}

fn valid_challenge(challenge: Challenge) -> bool {
    (64..=0x0001_0000).contains(&challenge.kib)
        && challenge.kib.is_power_of_two()
        && (1..=34).contains(&challenge.bits)
}

fn check_batch(lease: u64, batch: &[Work], ttl: Duration) -> Result<()> {
    ensure!(
        lease != 0 && (1..=64).contains(&batch.len()),
        "invalid lease or batch size"
    );
    ensure!(
        (Duration::from_millis(1)..=Duration::from_secs(30)).contains(&ttl),
        "invalid lease duration"
    );
    check_work(batch)
}

fn check_work(batch: &[Work]) -> Result<()> {
    let generation = batch.first().context("empty assignment")?.generation;
    for (index, work) in batch.iter().enumerate() {
        let duplicate = batch.iter().take(index).any(|other| other.id == work.id);
        ensure!(
            work.generation == generation && !duplicate,
            "mixed generation or duplicate work"
        );
        ensure!(valid_challenge(work.challenge), "invalid challenge");
        check_range(work)?;
    }
    Ok(())
}

fn check_range(work: &Work) -> Result<()> {
    ensure!(
        (1..=4096).contains(&work.attempts),
        "invalid attempt budget"
    );
    let last_offset = u64::from(work.attempts.saturating_sub(1));
    ensure!(
        work.start.checked_add(last_offset).is_some(),
        "nonce range overflows u64"
    );
    Ok(())
}

fn encode(work: &Work) -> protocol::Item {
    protocol::Item {
        generation: work.generation,
        id: work.id,
        x: work.pixel.x.into(),
        y: work.pixel.y.into(),
        rgb: work.pixel.rgb.to_vec(),
        epoch: work.challenge.epoch.to_vec(),
        bits: work.challenge.bits.into(),
        kib: work.challenge.kib,
        start: work.start,
        attempts: work.attempts,
    }
}

pub(crate) fn encode_assignment(
    lease: u64,
    batch: &[Work],
    ttl: Duration,
) -> Result<protocol::Assignment> {
    check_batch(lease, batch, ttl)?;
    Ok(protocol::Assignment {
        lease,
        ttl_ms: ttl.as_millis().try_into()?,
        items: batch.iter().map(encode).collect(),
    })
}

fn decode(task: protocol::Item) -> Result<Work> {
    Ok(Work {
        generation: task.generation,
        id: task.id,
        start: task.start,
        attempts: task.attempts,
        pixel: Pixel {
            x: task.x.try_into()?,
            y: task.y.try_into()?,
            rgb: task.rgb.try_into().ok().context("invalid RGB")?,
        },
        challenge: Challenge {
            epoch: task.epoch.try_into().ok().context("invalid epoch")?,
            kib: task.kib,
            bits: task.bits.try_into()?,
        },
    })
}

type Batch = (Vec<Work>, Duration);
pub(crate) fn decode_assignment(batch: protocol::Assignment) -> Result<Batch> {
    ensure!(batch.items.len() <= 64, "oversized work batch");
    let ttl = Duration::from_millis(batch.ttl_ms.into());
    let work = batch
        .items
        .into_iter()
        .map(decode)
        .collect::<Result<Vec<_>>>()?;
    check_batch(batch.lease, &work, ttl)?;
    Ok((work, ttl))
}

pub(crate) struct Lease {
    pub number: u64,
    pub deadline: Instant,
    pub work: Vec<Work>,
}

fn matches_work(work: &Work, outcome: &Outcome) -> bool {
    let matching = work.generation == outcome.generation && work.id == outcome.id;
    let within_budget = outcome.hashes <= work.attempts;
    matching
        && within_budget
        && outcome.nonce.is_none_or(|nonce| {
            outcome.hashes > 0 && nonce.wrapping_sub(work.start) < u64::from(work.attempts)
        })
}

impl Lease {
    pub(crate) fn key(&self) -> Option<BatchKey> {
        self.work.first().map(BatchKey::from)
    }

    pub(crate) fn overlaps(&self, batch: &[Work]) -> bool {
        self.work.iter().any(|work| {
            batch
                .iter()
                .any(|other| work.generation == other.generation && work.id == other.id)
        })
    }

    pub(crate) fn accepts(&self, outcomes: &[Outcome]) -> bool {
        // check_work already established distinct IDs within the lease.
        self.deadline > Instant::now()
            && !outcomes.is_empty()
            && outcomes.len() == self.work.len()
            && self
                .work
                .iter()
                .zip(outcomes)
                .all(|(work, answer)| matches_work(work, answer))
    }
}

pub(crate) fn encode_results(lease: u64, outcomes: Vec<Outcome>) -> Payload {
    Payload::Results(protocol::Results {
        lease,
        items: outcomes
            .into_iter()
            .map(|outcome| protocol::Computed {
                generation: outcome.generation,
                id: outcome.id,
                nonce: outcome.nonce,
                hashes: outcome.hashes,
            })
            .collect(),
    })
}

pub(crate) fn decode_results(batch: protocol::Results) -> Result<Vec<Outcome>> {
    ensure!(
        (1..=64).contains(&batch.items.len()),
        "invalid result batch"
    );
    Ok(batch
        .items
        .into_iter()
        .map(|outcome| Outcome {
            generation: outcome.generation,
            id: outcome.id,
            nonce: outcome.nonce,
            hashes: outcome.hashes,
        })
        .collect())
}
