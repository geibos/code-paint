use super::*;

pub(super) async fn requested(link: &mut Link, depth: u32) -> Result<()> {
    ensure!(
        matches!(next(link).await?, Event::Pull { node, slots } if node == "worker" && slots == depth),
        "expected worker demand for {depth} slots"
    );
    Ok(())
}

#[tokio::test]
async fn only_an_online_worker_can_request_replace_and_withdraw() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let (mut worker, discover) = harness("worker", None);
    ensure!(!worker.pull(1), "queued a request before connecting");
    discover.send(vec![address.clone()]).await?;
    online(&mut coordinator, "worker").await?;
    online(&mut worker, "coordinator").await?;
    ensure!(!coordinator.pull(1), "coordinator sent worker demand");
    ensure!(!worker.pull(5), "requested more than a window");
    for depth in [2, 1, 4] {
        ensure!(worker.pull(depth), "failed to replace a pending request");
    }
    requested(&mut coordinator, 4).await?;
    ensure!(worker.pull(0), "could not withdraw");
    requested(&mut coordinator, 0).await?;
    block(&mut worker, &discover, address).await?;
    ensure!(!worker.pull(3), "requested work during a split");
    Ok(())
}

fn request(session: &str, slots: u32, after_cancel: u64) -> Frame {
    wire::frame(
        session,
        Payload::Pull(protocol::Pull {
            slots,
            after_cancel,
        }),
    )
}

// A pong on this stream proves the coordinator processed every preceding pull.
async fn barrier(peer: &mut Raw) -> Result<()> {
    peer.sender
        .send(wire::frame(&peer.session, Payload::Ping(91)))
        .await?;
    timeout(LIMIT, async {
        while let Some(frame) = peer.stream.message().await? {
            if matches!(wire::payload(frame, &peer.session)?, Payload::Pong(91)) {
                return Ok(());
            }
        }
        anyhow::bail!("missing pong")
    })
    .await?
}

#[tokio::test]
async fn unread_demand_is_replaced_then_discarded_on_disconnect() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    for depth in [4, 4, 0] {
        peer.sender.send(request(&peer.session, depth, 0)).await?;
    }
    barrier(&mut peer).await?;
    requested(&mut coordinator, 0).await?;
    peer.sender.send(request(&peer.session, 3, 0)).await?;
    barrier(&mut peer).await?;
    drop(peer);
    prefetch::retired(&coordinator).await?;
    offline(&mut coordinator).await?;
    let worker = join(&mut coordinator, address).await?;
    ensure!(worker.pull(1), "replacement could not request");
    requested(&mut coordinator, 1).await
}

#[tokio::test]
async fn replacement_request_never_overtakes_an_intervening_decline() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    ensure!(queue(&coordinator, 1, LIMIT)?, "assignment rejected");
    let lease = timeout(LIMIT, lease_number(&mut peer.stream)).await??;
    peer.sender.send(request(&peer.session, 2, 0)).await?;
    peer.sender
        .send(wire::frame(&peer.session, Payload::Decline(lease)))
        .await?;
    peer.sender.send(request(&peer.session, 4, 0)).await?;
    barrier(&mut peer).await?;
    declined(&mut coordinator, 1).await?;
    requested(&mut coordinator, 4).await
}

async fn fill_window(coordinator: &mut Link, first: &mut Link, second: &mut Link) -> Result<()> {
    let Event::Pull { node, slots: 4 } = next(coordinator).await? else {
        anyhow::bail!("expected a full window request")
    };
    let identity = node.as_str();
    let worker = match identity {
        "worker" => first,
        "second" => second,
        _ => anyhow::bail!("request from an unknown worker"),
    };
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    for number in 1..=4 {
        ensure!(
            coordinator.assign(identity.into(), vec![work(number)], until),
            "no offer"
        );
        prefetch::received(worker, number).await?;
    }
    Ok(())
}

#[tokio::test]
async fn simultaneous_workers_have_independent_requests_and_windows() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut first = join(&mut coordinator, address.clone()).await?;
    let (mut second, discover) = harness("second", None);
    discover.send(vec![address]).await?;
    online(&mut coordinator, "second").await?;
    online(&mut second, "coordinator").await?;
    ensure!(first.pull(4) && second.pull(4), "missing demand");
    for _ in 0..2 {
        fill_window(&mut coordinator, &mut first, &mut second).await?;
    }
    ensure!(coordinator.cancel(), "cancel rejected");
    cancelled(&mut first).await?;
    cancelled(&mut second).await
}

async fn cancel_with_pending_request(
    coordinator: &Link,
    peer: &mut Raw,
    previous: u64,
) -> Result<u64> {
    peer.sender
        .send(request(&peer.session, 4, previous))
        .await?;
    barrier(peer).await?;
    ensure!(coordinator.cancel(), "cancel rejected");
    timeout(LIMIT, async {
        while let Some(frame) = peer.stream.message().await? {
            if let Payload::Cancel(through) = wire::payload(frame, &peer.session)? {
                return Ok(through);
            }
        }
        anyhow::bail!("missing cancel")
    })
    .await?
}

#[tokio::test]
async fn cancel_invalidates_queued_and_in_transit_requests_even_without_a_lease() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    let mut previous = 0;
    for number in 1..=2 {
        let fence = cancel_with_pending_request(&coordinator, &mut peer, previous).await?;
        ensure!(queue(&coordinator, number, LIMIT)?, "refill rejected");
        let lease = timeout(LIMIT, lease_number(&mut peer.stream)).await??;
        peer.sender
            .send(request(&peer.session, 2, previous))
            .await?;
        peer.sender
            .send(wire::frame(&peer.session, Payload::Decline(lease)))
            .await?;
        declined(&mut coordinator, number).await?;
        peer.sender.send(request(&peer.session, 1, fence)).await?;
        requested(&mut coordinator, 1).await?;
        previous = fence;
    }
    Ok(())
}

#[tokio::test]
async fn worker_can_request_immediately_after_observing_each_cancel() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    for depth in [2, 4] {
        ensure!(worker.pull(1), "initial pull failed");
        ensure!(coordinator.cancel(), "cancel rejected");
        cancelled(&mut worker).await?;
        ensure!(worker.pull(depth), "could not request after cancel");
        requested(&mut coordinator, depth).await?;
    }
    Ok(())
}

#[tokio::test]
async fn malformed_or_misbound_pull_closes_the_stream() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    for (wrong_session, slots, version) in [(true, 1, 3), (false, 5, 3), (false, 2, 2)] {
        let peer = raw(&address).await?;
        online(&mut coordinator, "worker").await?;
        let session = if wrong_session {
            "another"
        } else {
            &peer.session
        };
        let mut frame = request(session, slots, 0);
        frame.version = version;
        peer.sender.send(frame).await?;
        offline(&mut coordinator).await?;
    }
    Ok(())
}

type TaggedReason = (u32, WaitReason);
const REASONS: [TaggedReason; 9] = [
    (0, WaitReason::Unknown),
    (1, WaitReason::Pricing),
    (2, WaitReason::Scheduler),
    (3, WaitReason::Verify),
    (4, WaitReason::Journal),
    (5, WaitReason::Publish),
    (6, WaitReason::Sync),
    (7, WaitReason::Tail),
    (8, WaitReason::Compute),
];

#[test]
fn wait_reasons_and_reserve_round_trip() -> Result<()> {
    for (tag, reason) in REASONS {
        let sample = Node {
            reserve_ms: 12_000,
            wait_reason: reason,
            ..node("worker")
        };
        let encoded = wire::peer(&sample);
        ensure!(encoded.wait_reason == tag, "wrong wire tag for {tag}");
        let decoded = wire::node(encoded)?;
        ensure!(
            decoded.wait_reason == reason && decoded.reserve_ms == 12_000,
            "bad telemetry"
        );
    }
    Ok(())
}

#[test]
fn reject_unknown_wait_reasons_and_excessive_reserve() -> Result<()> {
    for (wait_reason, reserve_ms) in [(9, 0), (0, 12_001)] {
        let invalid = protocol::Peer {
            reserve_ms,
            wait_reason,
            ..wire::peer(&node("worker"))
        };
        ensure!(
            wire::node(invalid).is_err(),
            "out-of-range telemetry accepted"
        );
    }
    Ok(())
}
