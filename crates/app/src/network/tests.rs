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

mod heartbeat;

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
    runtime.view.synced = true;
    runtime
}

fn pull(runtime: &mut Runtime, slots: u32) {
    runtime
        .network(Event::Pull {
            node: "worker".into(),
            slots,
        })
        .expect("request");
}

fn start(runtime: &mut Runtime, job: Job) {
    runtime.job = Some(job);
    runtime.refresh_demand();
    pull(runtime, 4);
}

fn take(node: &Node, job: &mut Job, queued: f64) -> usize {
    let available = job.available();
    super::allocate(node, job, available, queued).len()
}

fn local_share(peer: Node, measured: f64, price: Challenge, count: u16) -> usize {
    let mut runtime = coordinator(peer, measured);
    start(&mut runtime, priced(count, price));
    let mut ready = runtime.ready_pool(0);
    reserve_for(&mut runtime, &mut ready, 0).len()
}

#[tokio::test]
async fn single_pixel_bursts_rotate_even_to_the_slowest_worker() {
    let mut runtime = coordinator(remote(1.0, 0.0), 0.0);
    start(&mut runtime, staged_job());
    runtime.distribute();
    assert_eq!(
        runtime.local_node.inflight, 1,
        "local node got the first pixel"
    );
    let _first = next_computation(&mut runtime).await;
    runtime.cancel_leases();
    start(&mut runtime, staged_job());
    let peer = runtime.view.nodes.last().expect("peer");
    assert!(runtime.eligible(peer, 0), "peer ready");
    runtime.distribute();
    // No LAN link here: even a failed offer consumes its finite grant.
    assert!(
        !runtime.eligible(runtime.view.nodes.last().expect("peer"), 0),
        "peer had first refusal"
    );
}

#[test]
fn fifo_portion_respects_capacity_and_round_trip_without_latency_weighting() {
    let batch_size = |latency, capacity| {
        let mut peer = remote(4_096.0, latency);
        peer.capacity = capacity;
        take(&peer, &mut priced(128, PRICE), 0.0)
    };
    assert_eq!(batch_size(0.0, 64), 16, "local portion");
    assert_eq!(batch_size(250.0, 64), 16, "same portion over LAN");
    assert_eq!(batch_size(11_750.0, 64), 2, "allow for return and variance");
    assert_eq!(batch_size(250.0, 2), 2, "respect worker capacity");
    assert_eq!(batch_size(2_000.0, 4_096), 16, "large advertised capacity");
}

#[test]
fn cheap_hashes_do_not_inflate_the_lease_budget() {
    let price = Challenge {
        bits: 10,
        kib: 64,
        ..PRICE
    };
    let mut peer = remote(1_024.0, 2_000.0);
    peer.profile.cpu_hps = 64.0;
    peer.active_rate = 0.0;
    for measured in [1_024.0, 16_384.0] {
        peer.cpu_hps = measured;
        let size = take(&peer, &mut priced(64, price), 0.0);
        // At 64 × 1024 KiB/s a 1024-attempt, 64 KiB slice takes one second.
        assert_eq!(size, 5, "half of the 10 s left after RTT");
    }
}

#[test]
fn scarce_work_is_shared_evenly_regardless_of_calibration_or_latency() {
    let faster = local_share(remote(32_768.0, 0.0), 131_072.0, PRICE, 16);
    let delayed = local_share(remote(32_768.0, 250.0), 0.0, PRICE, 16);
    assert_eq!(faster, 8, "no GPU bonus");
    assert_eq!(delayed, 8, "no LAN penalty");
    assert_eq!(local_share(remote(1.0, 0.0), 0.0, PRICE, 2), 1, "one each");
}

#[test]
fn actual_cost_only_shrinks_portions_at_the_lease_boundary() {
    let peer = remote(1_024.0, 0.0);
    let hard = Challenge { bits: 10, ..PRICE };
    let heavy = Challenge {
        kib: 8_192,
        ..PRICE
    };
    assert_eq!(
        take(&peer, &mut priced(64, PRICE), 0.0),
        16,
        "room to spare"
    );
    assert_eq!(take(&peer, &mut priced(64, hard), 0.0), 6, "attempts");
    assert_eq!(take(&peer, &mut priced(64, heavy), 0.0), 3, "memory");
    assert_eq!(take(&peer, &mut priced(1, heavy), 0.0), 1, "last pixel");
}

fn assign_peer(runtime: &mut Runtime, until: Instant) -> Outcome {
    let current = lease(runtime.job.as_mut().expect("job"));
    let flight = Flight {
        key: BatchKey::from(&current),
        until,
        units: 16_384.0,
        attempts: 256.0,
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
    runtime.view.synced = true;
    runtime.job = Some(priced(count, Challenge { kib: 64, ..PRICE }));
    pull(&mut runtime, 4);
    let current = assign_peer(&mut runtime, deadline());
    (runtime, current)
}

#[tokio::test]
async fn pricing_requires_unspent_pull_credit_even_with_stale_idle_stats() {
    let (mut runtime, _) = active_peer(&remote(4_096.0, 2.0), 2);
    assert!(runtime.has_work_demand(), "worker requested more than one");
    pull(&mut runtime, 1);
    runtime.view.nodes.last_mut().expect("peer").inflight = 0;
    assert!(!runtime.has_work_demand(), "credit already in use");
    pull(&mut runtime, 2);
    assert!(runtime.has_work_demand(), "one more permitted");
    pull(&mut runtime, 0);
    assert!(!runtime.has_work_demand(), "withdrawn");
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
    start(&mut runtime, staged_job());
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
fn connected_worker_without_a_pull_does_not_spend_an_attempt() {
    let mut runtime = app();
    runtime.online(remote(32_768.0, 0.0));
    runtime.view.phase = Phase::Running;
    runtime.job = Some(staged_job());
    runtime.distribute();
    let job = runtime.job.as_mut().expect("running job");
    assert!(job.changes().is_empty(), "no lease without explicit credit");
    assert_eq!(job.available(), 1, "work still ready");
}

#[tokio::test]
async fn long_reserve_still_fills_the_window_and_replaces_a_completed_slot() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.view.synced = true;
    runtime.local_node.capacity = 1;
    runtime.local_node.profile.threads = 1;
    runtime.local_node.profile.cpu_hps = 8.0;
    runtime.advertise();
    runtime.pipeline = Some(Pipeline::new(Client::dry()));
    runtime.job = Some(priced(5, Challenge { kib: 64, ..PRICE }));
    runtime.distribute();
    assert_eq!(runtime.local_node.inflight, 4, "four two-second slices fit");
    let completed = next_computation(&mut runtime).await;
    assert_eq!(runtime.local_node.inflight, 3, "only one reply consumed");
    runtime.distribute();
    assert_eq!(runtime.local_node.inflight, 4, "immediate refill");
    let live = runtime.deadlines.get(&runtime.local_node.id, completed);
    assert!(live.is_none(), "the fourth slot contains new work");
    assert_eq!(runtime.job.expect("job").leased(), 4, "no overbooking");
}

#[test]
fn full_outbox_cannot_exhaust_an_unattempted_pixel() {
    let mut runtime = app();
    runtime.online(remote(32_768.0, 0.0));
    runtime.view.phase = Phase::Running;
    runtime.job = Some(staged_job());
    for _ in 0..6 {
        pull(&mut runtime, 4);
        runtime.distribute();
        assert_eq!(runtime.ready_pool(0).workers, 0, "wait for fresh demand");
        assert!(runtime.deadlines.is_empty(), "no slot lost");
    }
    let job = runtime.job.expect("job");
    assert_eq!(job.unresolved(), 0, "no delivered assignment");
    assert_eq!(job.available(), 1, "the next worker may try");
}

#[test]
fn queue_rejection_waits_for_a_fresh_request() {
    let mut runtime = app();
    let peer = remote(0.0, 0.0);
    runtime
        .network(Event::Online(peer.clone()))
        .expect("connected");
    runtime.view.phase = Phase::Running;
    start(&mut runtime, staged_job());
    runtime.distribute();
    runtime
        .network(Event::Stats(peer))
        .expect("next advertisement");
    assert_eq!(
        runtime.ready_pool(0).workers,
        0,
        "stats cannot renew demand"
    );
    pull(&mut runtime, 1);
    assert_eq!(runtime.ready_pool(0).workers, 1, "peer ready to retry");
    let job = runtime.job.expect("active job");
    assert_eq!(job.available(), 1, "work returned to the queue");
}

fn undelivered(reply: Outcome) -> Event {
    Event::Undelivered {
        node: "worker".into(),
        batch: BatchKey::from(&reply),
    }
}

#[tokio::test]
async fn only_pre_delivery_failures_are_refundable() {
    let (mut runtime, sibling) = active_peer(&remote(4_096.0, 1.0), 2);
    for _ in 0..5 {
        pull(&mut runtime, 4);
        let offer = assign_peer(&mut runtime, deadline());
        runtime.network(undelivered(offer)).expect("not sent");
        assert_eq!(runtime.ready_pool(1).workers, 0, "no immediate retry");
    }
    pull(&mut runtime, 4);
    let sent = assign_peer(&mut runtime, deadline());
    runtime.network(declined(sent)).expect("real decline");
    runtime.network(undelivered(sent)).expect("stale notice");
    runtime.receive_results(Some("worker"), &[sibling]);
    let job = runtime.job.as_mut().expect("job");
    assert_eq!(job.available(), 2, "reissue and sibling progress");
    assert_one_decline(job);
}

fn assert_one_decline(job: &mut Job) {
    let charged = Mark::Budget {
        slices: 1,
        conflicts: 0,
        revoked: 1,
    };
    assert_eq!(
        job.changes().last(),
        Some(&(1, charged)),
        "only one real decline"
    );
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
    runtime.local_node.profile.cpu_hps = 4_096.0;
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
fn worker_can_request_before_the_first_task_and_withdraw_while_unavailable() {
    let mut runtime = worker();
    assert_eq!(runtime.desired_depth(), 4, "full window on connect");
    let mut leader = runtime.view.nodes.last().expect("coordinator").clone();
    leader.job_active = true;
    runtime.network(Event::Stats(leader)).expect("new pass");
    runtime
        .network(assignment(deadline()))
        .expect("first lease");
    assert_eq!(runtime.desired_depth(), 4, "total depth, not a delta");
    runtime.local_node.capacity = 0;
    assert_eq!(runtime.desired_depth(), 0, "withdraw before calibration");
    runtime.local_node.capacity = 1;
    runtime.offline("leader");
    assert_eq!(runtime.desired_depth(), 0, "no request after disconnect");
}

#[test]
fn over_capacity_work_is_declined_without_disturbing_the_running_batch() {
    let mut runtime = worker();
    let mut job = priced(3, Challenge { kib: 64, ..PRICE });
    let first = job.assign("worker", 1);
    let key = BatchKey::from(&first[0]);
    runtime.receive_work(first, deadline());
    runtime.receive_work(job.assign("worker", 2), deadline());
    assert_eq!(runtime.local_node.inflight, 1, "capacity is per portion");
    let current = runtime.deadlines.get(&runtime.local_node.id, key);
    assert!(current.is_some(), "keep the live assignment");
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

fn reserve_for(runtime: &mut Runtime, ready: &mut Ready, index: usize) -> Vec<Work> {
    let node = &mut runtime.view.nodes[index];
    let job = runtime.job.as_mut().expect("job");
    let limit = ready.share(job.available());
    let committed = runtime.deadlines.committed(&node.id);
    let work = super::allocate(node, job, limit, committed);
    let flight = Flight::new(&work, deadline()).expect("nonempty share");
    assert!(runtime.deadlines.reserve(node, flight), "free slot");
    work
}

#[test]
fn four_rounds_take_disjoint_fifo_portions_for_both_workers() {
    let mut runtime = coordinator(remote(8_192.0, 0.0), 24_576.0);
    start(&mut runtime, priced(129, PRICE));
    let mut targets = (0..128).map(pixel);
    for slot in 0..4 {
        let mut ready = runtime.ready_pool(slot);
        let fast = reserve_for(&mut runtime, &mut ready, 0);
        let slow = reserve_for(&mut runtime, &mut ready, 1);
        assert_eq!((fast.len(), slow.len()), (16, 16), "equal portions");
        let issued = fast.iter().chain(&slow).map(|work| work.pixel);
        assert!(issued.eq(targets.by_ref().take(32)), "FIFO without repeats");
    }
    assert_eq!(runtime.job.expect("job").available(), 1, "no fifth offer");
    for node in &runtime.view.nodes {
        assert_eq!(node.inflight, 4, "both windows filled");
    }
}

#[test]
fn active_throughput_not_wall_time_bounds_the_deadline() {
    let mut peer = remote(1.0, 0.0);
    peer.profile.cpu_hps = 256.0;
    let mut size = |rate| {
        peer.active_rate = rate;
        take(&peer, &mut priced(64, PRICE), 0.0)
    };
    assert_eq!(size(0.0), 6, "cold start uses calibration");
    assert_eq!(size(8_388_608.0), 16, "active rate permits a full portion");
    assert_eq!(size(131_072.0), 3, "a slowdown shrinks the next portion");
}

#[test]
fn cheap_local_prefetch_obeys_window_and_stop_reclaims_all_slots() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.local_node.capacity = 1;
    runtime.local_node.profile.threads = 1;
    runtime.local_node.profile.cpu_hps = 32_768.0;
    runtime.advertise();
    runtime.job = Some(priced(5, Challenge { kib: 64, ..PRICE }));
    runtime.distribute();
    runtime.distribute();
    let job = runtime.job.as_ref().expect("active job");
    assert_eq!(job.leased(), 4, "submit the reserve before the first reply");
    assert_eq!(job.available(), 1, "never consume a fifth slice");
    assert_eq!(runtime.local_node.inflight, 4, "all slots visible");
    runtime.cancel_leases();
    assert_eq!(runtime.job.expect("job").available(), 5, "returned on stop");
    assert_eq!(runtime.local_node.reserve_ms, 0, "no stale time");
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
    pull(&mut runtime, 2);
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
    assert_eq!(runtime.ready_pool(0).workers, 0, "previous credits revoked");
    pull(&mut runtime, 2);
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
    start(&mut runtime, job);
    let mut first = runtime.ready_pool(0);
    let priced_job = runtime.job.as_mut().expect("priced job");
    for node in &runtime.view.nodes {
        let limit = first.share(priced_job.available());
        let batch = super::allocate(node, priced_job, limit, 0.0);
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
    let mut job = priced(1, PRICE);
    let size = take(&peer, &mut job, 3_100_000.0);
    assert_eq!(size, 0, "one second slice will miss the deadline");
    assert_eq!(job.available(), 1, "available to an idle worker");
    assert!(job.changes().is_empty(), "no speculative charge");
}

#[test]
fn partial_tail_goes_to_a_running_executor_in_the_same_dispatch() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.local_node.capacity = 64;
    runtime.local_node.profile.threads = 1;
    runtime.local_node.profile.cpu_hps = 32_768.0;
    runtime.advertise();
    runtime.job = Some(priced(49, Challenge { kib: 64, ..PRICE }));
    runtime.distribute();
    assert_eq!(
        runtime.local_node.inflight, 4,
        "three full portions and one point"
    );
    assert_eq!(
        runtime.job.expect("job").leased(),
        49,
        "no coalescing delay"
    );
}

#[test]
fn reserve_budget_accounts_for_the_earlier_lease() {
    let peer = remote(1_024.0, 2_000.0);
    let size = |units| take(&peer, &mut priced(64, PRICE), units);
    assert_eq!(size(0.0), 16, "one full portion after allowing for RTT");
    assert_eq!(size(5_242_880.0), 10, "five seconds of prior work queued");
}

#[tokio::test]
async fn only_a_pull_after_the_reply_can_replace_a_spent_grant() {
    let (mut runtime, first) = active_peer(&remote(32_768.0, 0.0), 8);
    for _ in 1..4 {
        let _sibling = assign_peer(&mut runtime, deadline());
    }
    pull(&mut runtime, 4);
    runtime.receive_results(Some("worker"), &[first]);
    assert_eq!(runtime.ready_pool(3).workers, 0, "no early grant");
    pull(&mut runtime, 4);
    pull(&mut runtime, 4);
    assert_eq!(runtime.ready_pool(3).workers, 1, "immediate refill");
    let next = assign_peer(&mut runtime, deadline());
    runtime.receive_results(Some("worker"), &[first]);
    let leased = runtime.job.as_ref().expect("job").leased();
    assert_eq!(leased, 4, "stale reply keeps the replacement");
    runtime.receive_results(Some("worker"), &[next]);
    assert_eq!(runtime.ready_pool(3).workers, 0, "no doubled credit");
    pull(&mut runtime, 4);
    pull(&mut runtime, 0);
    assert_eq!(runtime.ready_pool(3).workers, 0, "withdrawal");
}

#[test]
fn old_or_unregistered_requests_cannot_authorize_dispatch() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.job = Some(staged_job());
    pull(&mut runtime, 1);
    runtime.online(remote(32_768.0, 0.0));
    assert_eq!(runtime.ready_pool(0).workers, 0, "unknown session");
    pull(&mut runtime, 1);
    runtime.job = Some(staged_job());
    assert_eq!(runtime.ready_pool(0).workers, 0, "old pass");
    pull(&mut runtime, 2);
    runtime.cancel_leases();
    assert_eq!(runtime.ready_pool(0).workers, 0, "stop clears demand");
    runtime.view.phase = Phase::Paused;
    pull(&mut runtime, 4);
    runtime.view.phase = Phase::Running;
    assert_eq!(runtime.ready_pool(0).workers, 0, "pull during pause");
}

#[tokio::test]
async fn lost_sync_prevents_dispatch_without_discarding_existing_answers() {
    let (mut runtime, first) = active_peer(&remote(4_096.0, 0.0), 3);
    runtime.view.synced = false;
    runtime.distribute();
    runtime.receive_results(Some("worker"), &[first]);
    let job = runtime.job.expect("active job");
    assert_eq!(job.leased(), 0, "valid reply consumed");
    assert_eq!(job.available(), 3, "no assignment while unsynchronized");
}

#[test]
fn a_short_burst_is_not_split_into_window_sized_fragments() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.local_node.capacity = 64;
    runtime.local_node.profile.threads = 1;
    runtime.local_node.profile.cpu_hps = 32_768.0;
    runtime.advertise();
    runtime.job = Some(priced(16, Challenge { kib: 64, ..PRICE }));
    runtime.distribute();
    assert_eq!(runtime.local_node.inflight, 1, "one useful batch");
    assert_eq!(
        runtime.job.expect("job").leased(),
        16,
        "idle slots left for new prices"
    );
}

#[tokio::test]
async fn dispatch_reserves_return_capacity_across_successive_offers() {
    let mut runtime = app();
    runtime.view.phase = Phase::Running;
    runtime.view.synced = true;
    runtime.local_node.capacity = 2;
    runtime.local_node.profile.threads = 1;
    runtime.local_node.profile.cpu_hps = 32_768.0;
    runtime.advertise();
    runtime.pipeline = Some(Pipeline::new(Client::dry()));
    runtime.job = Some(priced(2048, Challenge { kib: 64, ..PRICE }));
    let room = runtime.dispatch_room();
    let job = runtime.job.as_mut().expect("active job");
    for offset in (3..room).step_by(64) {
        let _leases = job.assign("prior", room.saturating_sub(offset));
    }
    runtime.distribute();
    assert_eq!(runtime.local_node.inflight, 2, "two plus one point");
    assert_eq!(runtime.job.expect("job").leased(), room, "no overbooking");
}

#[test]
fn reserve_uses_active_units_not_wall_clock_hashes() {
    let mut node = remote(1_024.0, 0.0);
    node.cpu_hps = 0.0;
    let mut flights = Flights::default();
    let batch = priced(2, PRICE).assign("worker", 2);
    let flight = Flight::new(&batch, deadline()).expect("two slices");
    assert!(flights.reserve(&mut node, flight), "available slot");
    let reserve = |peer: &Node| flights.reserve_ms(peer, |_| 1 << 17);
    assert_eq!(reserve(&node), 375, "measured work is deducted once");
    node.active_rate = 0.0;
    node.profile.cpu_hps = 512.0;
    assert_eq!(reserve(&node), 750, "calibrated fallback");
    node.profile.cpu_hps = 1.0;
    assert_eq!(reserve(&node), 12_000, "wire-safe estimate");
}

#[test]
fn worker_retries_only_after_timeout_or_a_real_transition() {
    let mut flights = Flights::default();
    let now = Instant::now();
    assert!(flights.request_due(4, 0, now), "first request");
    flights.request_sent(4, now);
    assert!(!flights.request_due(4, 1, now), "no duplicate on receipt");
    assert!(flights.request_due(0, 4, now), "immediate withdrawal");
    let later = now.checked_add(Duration::from_secs(1)).expect("retry");
    assert!(flights.request_due(4, 3, later), "bounded retry");
    assert!(!flights.request_due(4, 4, later), "no pull when full");
    flights.renew();
    assert!(flights.request_due(4, 3, now), "freshly released slot");
    flights.request_sent(0, now);
    assert!(!flights.request_due(0, 0, later), "no withdrawal heartbeat");
}

fn short_reply(flights: &mut Flights, node: &mut Node, job: &mut Job) {
    let first = job.assign("worker", 1);
    let flight = Flight::new(&first, deadline()).expect("first");
    assert!(flights.reserve(node, flight), "first slot");
    let outcome = Outcome {
        hashes: 32,
        nonce: Some(first[0].start),
        ..no_nonce(&first[0])
    };
    assert!(
        flights.complete("worker", flight.key, &[outcome]),
        "completed"
    );
}

#[test]
fn early_returns_reduce_soft_forecast_but_not_the_cost_reserved_for_deadlines() {
    let mut node = remote(1_024.0, 0.0);
    let mut job = priced(3, PRICE);
    let mut flights = Flights::default();
    short_reply(&mut flights, &mut node, &mut job);
    short_reply(&mut flights, &mut node, &mut job);
    let next = Flight::new(&job.assign("worker", 1), deadline()).expect("next");
    assert!(flights.reserve(&mut node, next), "second slot");
    assert!(flights.reserve_ms(&node, |_| 0) < 180, "shorter forecast");
    node.rtt_ms = 11_520.0;
    let size = take(&node, &mut priced(1, PRICE), flights.committed(&node.id));
    assert_eq!(size, 0, "deadline still needs two full slices");
}

#[test]
fn progress_beyond_a_forecast_never_consumes_an_untouched_sibling() {
    let mut node = remote(1_024.0, 0.0);
    let mut job = priced(7, PRICE);
    let mut flights = Flights::default();
    short_reply(&mut flights, &mut node, &mut job);
    short_reply(&mut flights, &mut node, &mut job);
    let head = Flight::new(&job.assign("worker", 4), deadline()).expect("head");
    let tail = Flight::new(&job.assign("worker", 1), deadline()).expect("tail");
    assert!(flights.reserve(&mut node, head), "first slot");
    assert!(flights.reserve(&mut node, tail), "second slot");
    let measured = |key| if key == head.key { 1 << 20 } else { 0 };
    let before = flights.reserve_ms(&node, measured);
    let _finished = flights.remove(&node.id, head.key);
    let after = flights.reserve_ms(&node, measured);
    assert!(after > 0, "untouched work has a cost");
    assert_eq!(before, after, "no fictitious drop then jump on completion");
}

#[test]
fn a_high_reserve_does_not_block_another_portion_inside_the_lease() {
    let peer = remote(512.0, 0.0);
    let mut job = priced(17, PRICE);
    let size = take(&peer, &mut job, 1_048_576.0);
    assert_eq!(size, 10, "two seconds queued, five seconds safe to offer");
    assert_eq!(job.available(), 7, "unassigned points stay in the pool");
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
