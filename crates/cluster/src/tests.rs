use super::*;
use anyhow::{Context as _, ensure};
use model::{Challenge, Pixel};
use protocol::{Frame, frame::Payload};
use tokio::{
    task::yield_now,
    time::{advance, pause, resume, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Streaming};
use uuid::Uuid;

mod prefetch;
mod pull;

const LOCAL: Lan = Lan {
    address: Ipv4Addr::LOCALHOST,
    mask: Ipv4Addr::new(255, 0, 0, 0),
    index: 1,
};
const LIMIT: Duration = Duration::from_secs(5);

fn node(identity: &str) -> Node {
    Node {
        id: identity.into(),
        name: "same-hostname".into(),
        capacity: 12,
        ..Node::default()
    }
}

pub(super) fn work(number: u64) -> Work {
    Work {
        generation: 9,
        id: number,
        pixel: Pixel {
            x: 7,
            y: 35,
            rgb: [5, 8, 123],
        },
        challenge: Challenge {
            epoch: [17; 16],
            bits: 19,
            kib: 256,
        },
        start: 777,
        attempts: 29,
    }
}

fn outcome(number: u64) -> Outcome {
    Outcome {
        generation: 9,
        id: number,
        nonce: Some(782),
        hashes: 6,
    }
}

pub(super) fn harness(identity: &str, listener: Option<TcpListener>) -> (Link, Announcements) {
    let (sender, receiver) = mpsc::channel(8);
    let (link, _) = launch(node(identity), LOCAL, listener, receiver);
    (link, sender)
}

pub(super) async fn leader(identity: &str) -> Result<(Link, Leader)> {
    let listener = TcpListener::bind((LOCAL.address, 0)).await?;
    let address = Leader {
        identity: identity.into(),
        addr: listener.local_addr()?,
        version: VERSION,
    };
    let (link, _) = harness(identity, Some(listener));
    Ok((link, address))
}

async fn next_non_heartbeat(link: &mut Link) -> Result<Event> {
    loop {
        let event = link.recv().await.context("link closed")?;
        if !matches!(event, Event::Heartbeat { .. }) {
            return Ok(event);
        }
    }
}

async fn next(link: &mut Link) -> Result<Event> {
    timeout(LIMIT, async {
        loop {
            let event = next_non_heartbeat(link).await?;
            if !matches!(event, Event::Notice(_) | Event::Stats(_)) {
                return Ok(event);
            }
        }
    })
    .await?
}

pub(super) async fn online(link: &mut Link, identity: &str) -> Result<()> {
    let Event::Online(peer) = next(link).await? else {
        anyhow::bail!("expected connection to {identity}");
    };
    ensure!(
        peer.id == identity && peer.capacity == 12 && peer.name == "same-hostname",
        "wrong peer"
    );
    Ok(())
}

async fn offline(link: &mut Link) -> Result<()> {
    ensure!(
        matches!(next(link).await?,Event::Offline(identity) if identity=="worker"),
        "expected disconnect, not results"
    );
    Ok(())
}

async fn cancelled(link: &mut Link) -> Result<()> {
    ensure!(
        matches!(next(link).await?,Event::Assigned{items:work,until} if work.is_empty() && until<=Clock::now()),
        "work not cancelled"
    );
    Ok(())
}

fn queue(link: &Link, number: u64, duration: Duration) -> Result<bool> {
    let until = Clock::now().checked_add(duration).context("deadline")?;
    Ok(link.assign("worker".into(), vec![work(number)], until))
}

pub(super) async fn assign(coordinator: &Link, worker: &mut Link, number: u64) -> Result<()> {
    ensure!(queue(coordinator, number, LIMIT)?, "assignment declined");
    let event = next(worker).await?;
    ensure!(
        matches!(event,Event::Assigned{items:batch,until} if batch==[work(number)] && until>Clock::now() && until.duration_since(Clock::now())<=LIMIT),
        "bad assignment"
    );
    Ok(())
}

async fn listen() -> Result<Option<TcpListener>> {
    Ok(Some(TcpListener::bind((LOCAL.address, 0)).await?))
}

#[tokio::test]
#[ignore = "requires IPv4 multicast loopback"]
async fn local_mdns_late_coordinator_stays_silent_until_join() -> Result<()> {
    let lan = discovery::select(Some(LOCAL.address))?;
    let service = format!("_cp-{:08x}._tcp.local.", Uuid::new_v4().as_fields().0);
    let mut worker = endpoint(node("worker"), lan, None, &service).await?;
    let mut first = endpoint(node("first"), lan, listen().await?, &service).await?;
    online(&mut first, "worker").await?;
    online(&mut worker, "first").await?;
    let mut late = endpoint(node("late"), lan, listen().await?, &service).await?;
    ensure!(
        matches!(next(&mut late).await?, Event::Conflict(true)),
        "late coordinator was not blocked"
    );
    drop(late);
    let mut joined = endpoint(node("late"), lan, None, &service).await?;
    online(&mut joined, "first").await?;
    online(&mut first, "late").await?;
    assign(&first, &mut worker, 17).await
}

struct Raw {
    sender: mpsc::Sender<Frame>,
    stream: Streaming<Frame>,
    session: String,
}

async fn raw(leader: &Leader) -> Result<Raw> {
    let mut client = transport::client(LOCAL, leader.addr).await?;
    let (sender, receiver) = mpsc::channel(2);
    sender.send(wire::hello(&node("worker"))).await?;
    let response = timeout(LIMIT, client.join(ReceiverStream::new(receiver))).await??;
    let mut stream = response.into_inner();
    let first = timeout(LIMIT, stream.message())
        .await??
        .context("no handshake")?;
    Ok(Raw {
        sender,
        stream,
        session: first.session,
    })
}

async fn lease_number(stream: &mut Streaming<Frame>) -> Result<u64> {
    while let Some(message) = stream.message().await? {
        if let Some(Payload::Assign(batch)) = message.payload {
            return Ok(batch.lease);
        }
    }
    anyhow::bail!("missing lease")
}

#[tokio::test]
async fn stale_stream_cannot_complete_work_after_reconnect() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let first = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    let old = first.session.clone();
    drop(first);
    offline(&mut coordinator).await?;
    let mut second = raw(&address).await?;
    ensure!(old != second.session, "session was reused");
    online(&mut coordinator, "worker").await?;
    ensure!(
        queue(&coordinator, 4, LIMIT)?,
        "did not accept the new lease"
    );
    let number = timeout(LIMIT, lease_number(&mut second.stream)).await??;
    let stale = wire::frame(&old, wire::encode_results(number, vec![outcome(4)]));
    second.sender.send(stale).await?;
    offline(&mut coordinator).await
}

async fn join(coordinator: &mut Link, address: Leader) -> Result<Link> {
    let (mut worker, seen) = harness("worker", None);
    seen.send(vec![address]).await?;
    online(coordinator, "worker").await?;
    online(&mut worker, "coordinator").await?;
    Ok(worker)
}

/// Cancel-safe: this test discards non-heartbeat measurements.
async fn next_heartbeat(link: &mut Link) -> Result<String> {
    loop {
        let event = link.recv().await.context("link closed")?;
        if let Event::Heartbeat { node, .. } = event {
            return Ok(node);
        }
    }
}

#[tokio::test]
async fn heartbeats_identify_the_remote_end_even_with_matching_names() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    for (link, expected) in [(&mut worker, "coordinator"), (&mut coordinator, "worker")] {
        let identity = timeout(LIMIT, next_heartbeat(link)).await??;
        ensure!(identity == expected, "expected {expected}, got {identity}");
    }
    Ok(())
}

async fn block(link: &mut Link, discover: &Announcements, mut address: Leader) -> Result<()> {
    address.identity = "competitor".into();
    discover.send(vec![address]).await?;
    ensure!(
        matches!(next(link).await?, Event::Conflict(true)),
        "missed direct conflict"
    );
    Ok(())
}

async fn clear(coordinator: &mut Link, discover: &Announcements) -> Result<()> {
    discover.send(vec![]).await?;
    ensure!(
        matches!(next(coordinator).await?, Event::Conflict(false)),
        "operator cannot resume"
    );
    ensure!(
        coordinator.acknowledge_clear(),
        "operator cannot clear the split"
    );
    Ok(())
}

#[tokio::test]
async fn direct_conflict_revokes_without_reissuing() -> Result<()> {
    let socket = TcpListener::bind((LOCAL.address, 0)).await?;
    let address = Leader {
        identity: "coordinator".into(),
        addr: socket.local_addr()?,
        version: VERSION,
    };
    let (mut coordinator, discover) = harness("coordinator", Some(socket));
    let mut worker = join(&mut coordinator, address.clone()).await?;
    assign(&coordinator, &mut worker, 11).await?;
    block(&mut coordinator, &discover, address).await?;
    cancelled(&mut worker).await?;
    ensure!(!queue(&coordinator, 12, LIMIT)?, "issued while blocked");
    ensure!(coordinator.cancel(), "cancel not accepted");
    cancelled(&mut worker).await?;
    clear(&mut coordinator, &discover).await?;
    assign(&coordinator, &mut worker, 13).await
}

fn invalid_outcomes() -> [Outcome; 5] {
    [
        outcome(3),
        Outcome {
            generation: 8,
            ..outcome(2)
        },
        Outcome {
            nonce: Some(806),
            ..outcome(2)
        },
        Outcome {
            hashes: 30,
            ..outcome(2)
        },
        outcome(1),
    ]
}

#[test]
fn duplicate_expired_and_unleased_results_are_rejected() -> Result<()> {
    let mut lease = pair()?;
    ensure!(
        lease.accepts(&[outcome(1), outcome(2)]),
        "valid results rejected"
    );
    for invalid in invalid_outcomes() {
        ensure!(
            !lease.accepts(&[outcome(1), invalid]),
            "accepted invalid result"
        );
    }
    lease.deadline = Instant::now();
    ensure!(
        !lease.accepts(&[outcome(1), outcome(2)]),
        "expired result accepted"
    );
    Ok(())
}

fn pair() -> Result<wire::Lease> {
    Ok(wire::Lease {
        number: 1,
        deadline: Instant::now().checked_add(LIMIT).context("clock")?,
        work: vec![work(1), work(2)],
    })
}

#[test]
fn results_must_be_a_full_ordered_batch() -> Result<()> {
    let lease = pair()?;
    for invalid in [vec![outcome(1)], vec![outcome(2), outcome(1)]] {
        ensure!(
            !lease.accepts(&invalid),
            "accepted truncated or unordered results"
        );
    }
    Ok(())
}

#[tokio::test]
async fn incompatible_hello_is_rejected_before_online() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    for version in [1, 2] {
        incompatible(&mut coordinator, &address, version).await?;
    }
    Ok(())
}

async fn incompatible(coordinator: &mut Link, address: &Leader, version: u32) -> Result<()> {
    let mut client = transport::client(LOCAL, address.addr).await?;
    let (sender, receiver) = mpsc::channel(2);
    let mut first = wire::hello(&node("worker"));
    first.version = version;
    sender.send(first).await?;
    let call = client.join(ReceiverStream::new(receiver));
    let status = timeout(LIMIT, call)
        .await?
        .err()
        .context("incompatible stream accepted")?;
    ensure!(status.code() == Code::FailedPrecondition, "wrong rejection");
    let event = timeout(LIMIT, coordinator.recv()).await?;
    ensure!(
        matches!(event,Some(Event::Notice(msg)) if msg.contains("version")),
        "operator was not warned"
    );
    Ok(())
}

#[tokio::test]
async fn same_names_late_join_cancel_reconnect_and_return() -> Result<()> {
    let (mut worker, discover) = harness("worker", None);
    let (mut coordinator, address) = leader("coordinator").await?;
    discover.send(vec![address.clone()]).await?;
    online(&mut worker, "coordinator").await?;
    online(&mut coordinator, "worker").await?;
    assign(&coordinator, &mut worker, 1).await?;
    ensure!(coordinator.cancel(), "cancel not accepted");
    cancelled(&mut worker).await?;
    assign(&coordinator, &mut worker, 2).await?;
    drop(worker);
    offline(&mut coordinator).await?;
    let mut replacement = join(&mut coordinator, address).await?;
    assign(&coordinator, &mut replacement, 3).await?;
    returns(&mut coordinator, replacement).await
}

pub(super) async fn returns(coordinator: &mut Link, worker: Link) -> Result<()> {
    for (number, accepted) in [(1, false), (2, false), (3, true), (3, false)] {
        ensure!(
            worker.return_batch(vec![outcome(number)]) == accepted,
            "wrong lease accepted"
        );
    }
    let event = next(coordinator).await?;
    ensure!(
        matches!(event,Event::Results{node,items:batch} if node=="worker" && batch==[outcome(3)]),
        "lost or stale result"
    );
    drop(worker);
    offline(coordinator).await
}

async fn observed(discover: &Announcements, leaders: Vec<Leader>) -> Result<()> {
    discover.send(leaders).await?;
    // Wait for the actor to consume this snapshot, not an arbitrary sleep.
    drop(timeout(LIMIT, discover.reserve_many(discover.max_capacity())).await??);
    Ok(())
}

#[tokio::test]
async fn mdns_refresh_and_loss_keep_the_original_lease() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let (mut worker, discover) = harness("worker", None);
    discover.send(vec![address.clone()]).await?;
    online(&mut coordinator, "worker").await?;
    online(&mut worker, "coordinator").await?;
    assign(&coordinator, &mut worker, 3).await?;
    for change in [vec![address.clone()], vec![], vec![address]] {
        observed(&discover, change).await?;
    }
    drop(discover);
    returns(&mut coordinator, worker).await
}

async fn disconnected(worker: &mut Link, expected: &str) -> Result<()> {
    let event = next(worker).await?;
    ensure!(
        matches!(event, Event::Offline(identity) if identity == expected),
        "did not retire {expected}"
    );
    reason(worker, "gRPC").await
}

#[tokio::test]
async fn latest_address_is_used_after_losing_a_healthy_session() -> Result<()> {
    let (mut first, address) = leader("coordinator").await?;
    let (mut second, replacement) = leader("coordinator").await?;
    let (mut worker, discover) = harness("worker", None);
    discover.send(vec![address]).await?;
    online(&mut first, "worker").await?;
    online(&mut worker, "coordinator").await?;
    observed(&discover, vec![replacement]).await?;
    assign(&first, &mut worker, 1).await?;
    drop(first);
    disconnected(&mut worker, "coordinator").await?;
    online(&mut second, "worker").await?;
    online(&mut worker, "coordinator").await?;
    assign(&second, &mut worker, 3).await?;
    returns(&mut second, worker).await
}

async fn split(link: &mut Link) -> Result<()> {
    ensure!(
        matches!(next(link).await?, Event::Conflict(true)) && link.blocked(),
        "silently elected a coordinator despite a live split"
    );
    Ok(())
}

#[tokio::test]
async fn live_grpc_and_another_id_still_form_a_split_after_mdns_loss() -> Result<()> {
    let (mut first, address) = leader("first").await?;
    let (mut second, replacement) = leader("second").await?;
    let (mut worker, discover) = harness("worker", None);
    discover.send(vec![address]).await?;
    online(&mut first, "worker").await?;
    online(&mut worker, "first").await?;
    observed(&discover, vec![]).await?;
    observed(&discover, vec![replacement]).await?;
    for link in [&mut worker, &mut first, &mut second] {
        split(link).await?;
    }
    drop(first);
    disconnected(&mut worker, "first").await?;
    ensure!(
        matches!(next(&mut worker).await?, Event::Conflict(false)),
        "split not cleared"
    );
    ensure!(worker.acknowledge_clear(), "missing clear latch");
    online(&mut worker, "second").await
}

async fn reason(link: &mut Link, expected: &str) -> Result<()> {
    let event = timeout(LIMIT, link.recv()).await?;
    ensure!(
        matches!(event, Some(Event::Notice(message)) if message.contains(expected)),
        "missing disconnect reason: {expected}"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn repeated_failures_emit_a_single_join_notice() -> Result<()> {
    let (mut worker, discover) = harness("worker", None);
    let unavailable = Leader {
        identity: "missing".into(),
        addr: (LOCAL.address, 0).into(),
        version: VERSION,
    };
    discover.send(vec![unavailable.clone()]).await?;
    reason(&mut worker, "join failed").await?;
    observed(&discover, vec![unavailable]).await?;
    ensure!(
        timeout(LIMIT, worker.recv()).await.is_err(),
        "retry spammed the operator"
    );
    Ok(())
}

#[tokio::test]
async fn silent_grpc_peer_is_removed_with_heartbeat_diagnostic() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    timeout(LIMIT, prefetch::ping(&mut peer)).await??;
    pause();
    advance(DEAD).await;
    offline(&mut coordinator).await?;
    reason(&mut coordinator, "heartbeat").await?;
    ensure!(!queue(&coordinator, 3, LIMIT)?, "retained dead session");
    Ok(())
}

#[tokio::test]
async fn worker_reports_split_to_both_coordinators_and_stops() -> Result<()> {
    let (mut left, first) = leader("first").await?;
    let (mut right, second) = leader("second").await?;
    let (mut worker, discover) = harness("worker", None);
    discover.send(vec![first.clone(), second]).await?;
    for link in [&mut worker, &mut left, &mut right] {
        split(link).await?;
    }
    discover.send(vec![first]).await?;
    ensure!(
        matches!(next(&mut worker).await?, Event::Conflict(false)),
        "did not clear conflict"
    );
    Ok(())
}

#[test]
fn nonce_range_includes_u64_max_but_never_wraps() -> Result<()> {
    let mut last = work(9);
    last.start = u64::MAX;
    last.attempts = 1;
    let mut frame = wire::encode_assignment(1, &[last], LIMIT)?;
    let (decoded, _) = wire::decode_assignment(frame.clone())?;
    ensure!(decoded == [last], "final nonce rejected");
    last.attempts = 2;
    frame.items.first_mut().context("missing work")?.attempts = 2;
    let outbound = wire::encode_assignment(1, &[last], LIMIT).is_err();
    let inbound = wire::decode_assignment(frame).is_err();
    ensure!(
        outbound && inbound,
        "overflow rejection: encode={outbound}, decode={inbound}"
    );
    Ok(())
}

type ChallengeParams = (u32, u32, u32);
const MALFORMED: [ChallengeParams; 7] = [
    (0, 1, 1),
    (0x0001_0001, 1, 1),
    (96, 1, 1),
    (64, 35, 3),
    (64, 0, 3),
    (64, 1, 0),
    (64, 1, 4097),
];
#[test]
fn malformed_challenge_is_not_forwarded() -> Result<()> {
    let valid = wire::encode_assignment(1, &[work(9)], LIMIT)?;
    for (kib, bits, attempts) in MALFORMED {
        let mut invalid = valid.clone();
        let task = invalid.items.first_mut().context("missing work")?;
        task.kib = kib;
        task.bits = bits;
        task.attempts = attempts;
        ensure!(
            wire::decode_assignment(invalid).is_err(),
            "bad challenge was forwarded"
        );
    }
    Ok(())
}

#[test]
fn output_queue_consumes_lease_time() -> Result<()> {
    let batch = wire::encode_assignment(1, &[work(4)], LIMIT)?;
    let frame = wire::frame("session", Payload::Assign(batch));
    let cutoff = Instant::now()
        .checked_add(Duration::from_secs(1))
        .context("deadline")?;
    let sent = transport::before_send(Ok((frame.clone(), Some(cutoff))))
        .context("dropped live lease")??;
    ensure!(
        matches!(sent.payload,Some(Payload::Assign(work)) if work.ttl_ms<=1000),
        "worker received full TTL again"
    );
    let late = transport::before_send(Ok((frame, Some(Instant::now()))));
    ensure!(late.is_none(), "late offer interfered with another lease");
    Ok(())
}

#[tokio::test]
async fn queued_lease_is_not_retargeted_to_new_stream() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let first = join(&mut coordinator, address.clone()).await?;
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    let pending = coordinator
        .offer("worker".into(), vec![work(39)], until)
        .context("no session")?;
    drop(first);
    offline(&mut coordinator).await?;
    let mut second = join(&mut coordinator, address).await?;
    let sender = coordinator.offers.as_ref().context("not coordinator")?;
    sender.send(pending).await?;
    undelivered(&mut coordinator, 39).await?;
    assign(&coordinator, &mut second, 40).await
}

async fn declined(link: &mut Link, number: u64) -> Result<()> {
    let event = next(link).await?;
    ensure!(
        matches!(event,Event::Declined{node,generation:9,id:refused} if node=="worker" && refused==number),
        "no matching negative acknowledgement"
    );
    Ok(())
}

async fn undelivered(link: &mut Link, number: u64) -> Result<()> {
    let event = next(link).await?;
    ensure!(
        matches!(event, Event::Undelivered { node, batch } if node == "worker" && batch == BatchKey::from(&work(number))),
        "expected a pre-delivery rejection for {number}"
    );
    Ok(())
}

#[tokio::test]
async fn expired_and_busy_offers_are_reported_as_undelivered() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    ensure!(
        !queue(&coordinator, 1, Duration::ZERO)?,
        "queued expired lease"
    );
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    let mut pending = coordinator
        .offer("worker".into(), vec![work(2)], until)
        .context("no session")?;
    pending.until = Clock::now();
    let sender = coordinator.offers.as_ref().context("not coordinator")?;
    sender.send(pending).await?;
    undelivered(&mut coordinator, 2).await?;
    for number in 3..=6 {
        assign(&coordinator, &mut worker, number).await?;
    }
    ensure!(queue(&coordinator, 7, LIMIT)?, "offer not queued");
    undelivered(&mut coordinator, 7).await
}

async fn queued(link: &Link, count: usize) -> Result<()> {
    timeout(LIMIT, async {
        while link.events.len() < count {
            yield_now().await;
        }
    })
    .await?;
    Ok(())
}

async fn queued_splits() -> Result<Link> {
    let socket = TcpListener::bind((LOCAL.address, 0)).await?;
    let other = Leader {
        identity: "other".into(),
        addr: socket.local_addr()?,
        version: VERSION,
    };
    let (link, discover) = harness("coordinator", Some(socket));
    for change in [vec![other.clone()], vec![], vec![other], vec![]] {
        discover.send(change).await?;
    }
    queued(&link, 4).await?;
    Ok(link)
}

async fn consume_pair(link: &mut Link) -> Result<()> {
    ensure!(
        matches!(next(link).await?, Event::Conflict(true)),
        "missing split"
    );
    ensure!(
        matches!(next(link).await?, Event::Conflict(false)),
        "missing clear"
    );
    Ok(())
}

#[tokio::test]
async fn queued_clear_cannot_release_a_newer_split() -> Result<()> {
    let mut link = queued_splits().await?;
    let flag = link.block_flag();
    ensure!(link.blocked(), "publication resumed before pause");
    consume_pair(&mut link).await?;
    ensure!(
        !link.acknowledge_clear(),
        "older clear released newer conflict"
    );
    ensure!(
        flag.load(Ordering::Acquire),
        "stale clear unblocked queued publication"
    );
    consume_pair(&mut link).await?;
    ensure!(
        link.acknowledge_clear(),
        "did not release final acknowledged clear"
    );
    ensure!(!flag.load(Ordering::Acquire), "flag did not clear");
    Ok(())
}

#[tokio::test]
async fn detected_but_unprocessed_split_keeps_the_fence_closed() -> Result<()> {
    let mut link = queued_splits().await?;
    consume_pair(&mut link).await?;
    ensure!(!link.acknowledge_clear(), "early clear");
    consume_pair(&mut link).await?;
    link.shared.signal(Signal::Detected);
    ensure!(
        !link.acknowledge_clear() && link.blocked(),
        "in-flight conflict ignored"
    );
    Ok(())
}

#[tokio::test]
async fn publication_is_fenced_before_conflict_is_dequeued() -> Result<()> {
    let socket = TcpListener::bind((LOCAL.address, 0)).await?;
    let other = Leader {
        identity: "other".into(),
        addr: socket.local_addr()?,
        version: VERSION,
    };
    let (mut link, discover) = harness("coordinator", Some(socket));
    let flag = link.block_flag();
    discover.send(vec![other]).await?;
    queued(&link, 1).await?;
    ensure!(
        link.blocked() && flag.load(Ordering::Acquire),
        "queued conflict allows publish"
    );
    ensure!(
        matches!(next(&mut link).await?, Event::Conflict(true)),
        "expected conflict"
    );
    Ok(())
}

#[tokio::test]
async fn expiration_retires_only_the_shorter_lease() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    assign(&coordinator, &mut worker, 6).await?;
    ensure!(
        queue(&coordinator, 7, Duration::from_secs(1))?,
        "lease declined"
    );
    prefetch::received(&mut worker, 7).await?;
    pause();
    advance(Duration::from_secs(2)).await;
    prefetch::expired(&mut worker, 7).await?;
    ensure!(worker.return_batch(vec![outcome(6)]), "lost live lease");
    resume();
    prefetch::result(&mut coordinator, 6).await
}

#[tokio::test]
async fn missing_multicast_is_diagnostic_not_fatal() -> Result<()> {
    let (mut coordinator, events) = launch(
        node("first"),
        LOCAL,
        Some(TcpListener::bind((LOCAL.address, 0)).await?),
        mpsc::channel(1).1,
    );
    let (announcements, _) = mpsc::channel(1);
    let fault = anyhow::anyhow!("multicast blocked");
    coordinator.discover(Err(fault), announcements, events);
    let message = timeout(LIMIT, coordinator.recv()).await?;
    ensure!(
        matches!(message, Some(Event::Notice(msg)) if msg.contains("multicast")),
        "missing diagnostic"
    );
    ensure!(
        coordinator.advertise(node("first")),
        "not accepting measurements"
    );
    Ok(())
}

#[test]
fn excessive_or_truncated_assignment_is_not_forwarded() -> Result<()> {
    let mut valid = wire::encode_assignment(1, &[work(9)], LIMIT)?;
    let mut late = valid.clone();
    late.ttl_ms = 30_001;
    ensure!(wire::decode_assignment(late).is_err(), "unbounded deadline");
    let mut truncated = valid.clone();
    let task = truncated.items.first_mut().context("missing work")?;
    task.epoch.clear();
    ensure!(
        wire::decode_assignment(truncated).is_err(),
        "truncated epoch"
    );
    let prototype = valid.items.first().context("missing work")?.clone();
    valid.items = (0..65)
        .map(|number| protocol::Item {
            id: number,
            ..prototype.clone()
        })
        .collect();
    ensure!(wire::decode_assignment(valid).is_err(), "oversized batch");
    Ok(())
}
