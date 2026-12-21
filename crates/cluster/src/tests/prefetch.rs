use super::*;

pub(super) async fn received(worker: &mut Link, number: u64) -> Result<()> {
    ensure!(
        matches!(next(worker).await?,Event::Assigned{items:batch,..} if batch==[work(number)]),
        "missing assignment {number}"
    );
    Ok(())
}

pub(super) async fn expired(worker: &mut Link, number: u64) -> Result<()> {
    ensure!(
        matches!(next(worker).await?,Event::Expired(key) if key==BatchKey::from(&work(number))),
        "wrong lease expired"
    );
    ensure!(
        !worker.return_batch(vec![outcome(number)]),
        "expired lease returned"
    );
    Ok(())
}

pub(super) async fn result(link: &mut Link, number: u64) -> Result<()> {
    ensure!(
        matches!(next(link).await?, Event::Results { node, items } if node == "worker" && items == [outcome(number)]),
        "expected only the live result for {number}"
    );
    Ok(())
}

fn saturate(link: &Link, identity: &str) -> Result<()> {
    let measurement = Node {
        job_active: true,
        reserve_ms: 1850,
        wait_reason: WaitReason::Scheduler,
        ..node(identity)
    };
    for _ in 0..256 {
        ensure!(
            link.advertise(measurement.clone()),
            "could not coalesce measurements"
        );
    }
    Ok(())
}

#[tokio::test]
async fn full_window_returns_before_refill_demand_under_stats_pressure() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    for number in 1..=4 {
        assign(&coordinator, &mut worker, number).await?;
    }
    saturate(&worker, "worker")?;
    for number in (1..=4).rev() {
        ensure!(worker.return_batch(vec![outcome(number)]), "reply lost");
    }
    ensure!(!worker.return_batch(vec![outcome(2)]), "duplicate admitted");
    ensure!(worker.pull(3), "lost refill request");
    result(&mut coordinator, 4).await?;
    assign(&coordinator, &mut worker, 5).await?;
    for number in (1..=3).rev() {
        result(&mut coordinator, number).await?;
    }
    pull::requested(&mut coordinator, 3).await?;
    ensure!(worker.return_batch(vec![outcome(5)]), "refill failed");
    result(&mut coordinator, 5).await
}

#[tokio::test]
async fn declined_batch_frees_only_its_slot() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    assign(&coordinator, &mut worker, 1).await?;
    assign(&coordinator, &mut worker, 2).await?;
    ensure!(
        worker.decline(BatchKey::from(&work(1))),
        "failed to decline"
    );
    declined(&mut coordinator, 1).await?;
    assign(&coordinator, &mut worker, 3).await?;
    ensure!(
        !worker.decline(BatchKey::from(&work(1))),
        "stale decline accepted"
    );
    ensure!(worker.return_batch(vec![outcome(2)]), "sibling evicted");
    result(&mut coordinator, 2).await
}

#[tokio::test]
async fn cancel_fences_queued_work_and_old_job_stats_even_under_pressure() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut worker = join(&mut coordinator, address).await?;
    assign(&coordinator, &mut worker, 1).await?;
    assign(&coordinator, &mut worker, 2).await?;
    let stale = cancel_under_pressure(&coordinator)?;
    cancelled(&mut worker).await?;
    for number in [1, 2] {
        ensure!(
            !worker.return_batch(vec![outcome(number)]),
            "cancelled work survived"
        );
    }
    let sender = coordinator.offers.as_ref().context("worker")?;
    sender.send(stale).await?;
    undelivered(&mut coordinator, 3).await?;
    ensure!(!active(&mut worker).await?, "old stats revived the job");
    assign(&coordinator, &mut worker, 4).await?;
    ensure!(active(&mut worker).await?, "stats hid an assignment");
    Ok(())
}

async fn active(worker: &mut Link) -> Result<bool> {
    let stats = timeout(LIMIT, worker.recv())
        .await?
        .context("closed link")?;
    let Event::Stats(peer) = stats else {
        anyhow::bail!("expected measurements")
    };
    if !peer.job_active {
        ensure!(
            peer.reserve_ms == 0 && peer.wait_reason == WaitReason::Unknown,
            "cancel left stale scheduling telemetry"
        );
    }
    Ok(peer.job_active)
}

fn cancel_under_pressure(coordinator: &Link) -> Result<Offer> {
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    let offer = coordinator
        .offer("worker".into(), vec![work(3)], until)
        .context("no session")?;
    saturate(coordinator, "coordinator")?;
    let sender = coordinator.offers.as_ref().context("worker")?;
    let _held = sender.try_reserve_many(sender.max_capacity())?;
    ensure!(coordinator.cancel(), "cancel blocked by a full queue");
    Ok(offer)
}

async fn send(peer: &Raw, message: Payload) -> Result<()> {
    peer.sender
        .send(wire::frame(&peer.session, message))
        .await?;
    Ok(())
}

async fn issue(coordinator: &Link, peer: &mut Raw, number: u64) -> Result<u64> {
    ensure!(queue(coordinator, number, LIMIT)?, "no offer");
    timeout(LIMIT, lease_number(&mut peer.stream)).await?
}

#[tokio::test]
async fn old_results_and_declines_do_not_retire_new_or_sibling_leases() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    let first = issue(&coordinator, &mut peer, 1).await?;
    let second = issue(&coordinator, &mut peer, 2).await?;
    send(&peer, Payload::Decline(second)).await?;
    declined(&mut coordinator, 2).await?;
    let third = issue(&coordinator, &mut peer, 3).await?;
    send(&peer, Payload::Decline(second)).await?;
    for (lease, number) in [(second, 2), (third, 3), (first, 1)] {
        send(&peer, wire::encode_results(lease, vec![outcome(number)])).await?;
    }
    result(&mut coordinator, 3).await?;
    result(&mut coordinator, 1).await
}

#[tokio::test]
async fn incomplete_reply_rejects_only_its_lease() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    let batch = vec![work(1), work(2)];
    ensure!(
        coordinator.assign("worker".into(), batch, until),
        "no offer"
    );
    let first = timeout(LIMIT, lease_number(&mut peer.stream)).await??;
    let second = issue(&coordinator, &mut peer, 3).await?;
    send(&peer, wire::encode_results(first, vec![outcome(1)])).await?;
    declined(&mut coordinator, 1).await?;
    send(&peer, wire::encode_results(second, vec![outcome(3)])).await?;
    result(&mut coordinator, 3).await
}

pub(super) async fn ping(peer: &mut Raw) -> Result<()> {
    while let Some(message) = peer.stream.message().await? {
        if matches!(message.payload, Some(Payload::Ping(_))) {
            return Ok(());
        }
    }
    anyhow::bail!("no ping")
}

#[tokio::test]
async fn latest_measurements_arrive_while_pong_is_outstanding() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let mut peer = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    timeout(LIMIT, ping(&mut peer)).await??;
    let sample = Node {
        cpu_hps: 42.0,
        active_rate: 88_000.0,
        utilization: 0.75,
        inflight: 4,
        reserve_ms: 1580,
        wait_reason: WaitReason::Verify,
        job_active: true,
        ..node("coordinator")
    };
    ensure!(coordinator.advertise(sample), "sample rejected");
    let reading = timeout(LIMIT, active_stats(&mut peer)).await??;
    verify_stats(&reading)
}

async fn active_stats(peer: &mut Raw) -> Result<Node> {
    while let Some(message) = peer.stream.message().await? {
        if let Payload::Stats(remote) = wire::payload(message, &peer.session)?
            && remote.job_active
        {
            return wire::node(remote);
        }
    }
    anyhow::bail!("lost measurements")
}

fn verify_stats(reading: &Node) -> Result<()> {
    ensure!(
        reading.inflight == 4
            && reading.reserve_ms == 1580
            && reading.wait_reason == WaitReason::Verify
            && reading.active_rate.to_bits() == 88_000.0_f64.to_bits()
            && reading.utilization.to_bits() == 0.75_f64.to_bits()
            && reading.cpu_hps.to_bits() == 42.0_f64.to_bits(),
        "bad measurement"
    );
    Ok(())
}

#[tokio::test]
async fn cancel_reaches_full_window_while_coordinator_event_delivery_is_blocked() -> Result<()> {
    let socket = TcpListener::bind((LOCAL.address, 0)).await?;
    let address = Leader {
        identity: "coordinator".into(),
        addr: socket.local_addr()?,
        version: VERSION,
    };
    let (mut coordinator, events) =
        launch(node("coordinator"), LOCAL, Some(socket), mpsc::channel(1).1);
    let mut worker = join(&mut coordinator, address).await?;
    for number in 1..=4 {
        assign(&coordinator, &mut worker, number).await?;
    }
    let _held = events.try_reserve_many(events.capacity())?;
    ensure!(queue(&coordinator, 5, LIMIT)?, "offer not queued");
    let offers = coordinator.offers.as_ref().context("worker")?;
    drop(timeout(LIMIT, offers.reserve_many(offers.max_capacity())).await??);
    ensure!(coordinator.cancel(), "priority cancel rejected");
    cancelled(&mut worker).await
}

#[tokio::test]
async fn old_coordinator_is_diagnosed_before_dialing() -> Result<()> {
    let (mut worker, discover) = harness("worker", None);
    for version in [1, 2] {
        let legacy = Leader {
            identity: "old".into(),
            addr: (LOCAL.address, 0).into(),
            version,
        };
        discover.send(vec![legacy]).await?;
        reason(&mut worker, &format!("LAN v{version}")).await?;
    }
    Ok(())
}

pub(super) async fn retired(coordinator: &Link) -> Result<()> {
    let until = Clock::now().checked_add(LIMIT).context("deadline")?;
    timeout(LIMIT, async {
        while coordinator
            .offer("worker".into(), vec![work(1)], until)
            .is_some()
        {
            yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn only_consuming_replacement_online_enables_its_assignments() -> Result<()> {
    let (mut coordinator, address) = leader("coordinator").await?;
    let first = raw(&address).await?;
    online(&mut coordinator, "worker").await?;
    drop(first);
    retired(&coordinator).await?;
    let mut second = raw(&address).await?;
    ensure!(!queue(&coordinator, 1, LIMIT)?, "retargeted before Offline");
    offline(&mut coordinator).await?;
    ensure!(!queue(&coordinator, 2, LIMIT)?, "retargeted before Online");
    online(&mut coordinator, "worker").await?;
    let number = issue(&coordinator, &mut second, 3).await?;
    send(&second, wire::encode_results(number, vec![outcome(3)])).await?;
    result(&mut coordinator, 3).await
}

async fn offline_outbox(worker: &mut Link) -> Result<()> {
    queued(worker, 2).await?;
    ensure!(!worker.pull(2), "offline request queued");
    ensure!(
        !worker.return_batch(vec![outcome(1)]),
        "offline result queued"
    );
    disconnected(worker, "coordinator").await
}

#[tokio::test]
async fn reconnect_cannot_reuse_a_key_before_offline_is_consumed() -> Result<()> {
    let (mut original, address) = leader("coordinator").await?;
    let (mut replacement, other) = leader("coordinator").await?;
    let (mut worker, discover) = harness("worker", None);
    discover.send(vec![address]).await?;
    online(&mut original, "worker").await?;
    online(&mut worker, "coordinator").await?;
    assign(&original, &mut worker, 1).await?;
    observed(&discover, vec![other]).await?;
    drop(original);
    offline_outbox(&mut worker).await?;
    online(&mut replacement, "worker").await?;
    ensure!(!worker.pull(1), "requested before observing Online");
    online(&mut worker, "coordinator").await?;
    ensure!(worker.pull(3), "new request rejected");
    pull::requested(&mut replacement, 3).await?;
    assign(&replacement, &mut worker, 1).await?;
    ensure!(worker.return_batch(vec![outcome(1)]), "new reply rejected");
    result(&mut replacement, 1).await
}

struct Coordinator {
    session: String,
    output: transport::ResponseTx,
    input: Streaming<Frame>,
    _tasks: JoinSet<()>,
}

impl Coordinator {
    async fn start() -> Result<(Self, Link)> {
        let listener = TcpListener::bind((LOCAL.address, 0)).await?;
        let address = Leader {
            identity: "coordinator".into(),
            addr: listener.local_addr()?,
            version: VERSION,
        };
        let (sender, mut receiver) = mpsc::channel(2);
        let mut tasks = JoinSet::new();
        let _ = tasks.spawn(transport::serve(LOCAL, listener, sender, Arc::default()));
        let (mut worker, discover) = harness("worker", None);
        discover.send(vec![address]).await?;
        let Some(transport::Incoming::Join(peer)) = timeout(LIMIT, receiver.recv()).await? else {
            anyhow::bail!("missing worker")
        };
        let coordinator = Self::new(*peer, tasks);
        coordinator.send(Payload::Hello(wire::peer(&node("coordinator"))))?;
        online(&mut worker, "coordinator").await?;
        Ok((coordinator, worker))
    }

    fn new(peer: transport::Join, tasks: JoinSet<()>) -> Self {
        Self {
            session: Uuid::new_v4().to_string(),
            output: peer.output,
            input: peer.input,
            _tasks: tasks,
        }
    }

    fn send(&self, payload: Payload) -> Result<()> {
        self.output
            .try_send(Ok((wire::frame(&self.session, payload), None)))?;
        Ok(())
    }

    fn offer(&self, lease: u64, number: u64) -> Result<()> {
        let batch = wire::encode_assignment(lease, &[work(number)], LIMIT)?;
        self.send(Payload::Assign(batch))
    }

    async fn result(&mut self) -> Result<u64> {
        while let Some(message) = self.input.message().await? {
            if let Payload::Results(batch) = wire::payload(message, &self.session)? {
                return Ok(batch.lease);
            }
        }
        anyhow::bail!("missing result")
    }
}

#[tokio::test]
async fn cancellation_and_expiry_from_an_older_lease_do_not_evict_a_refill() -> Result<()> {
    let (mut peer, mut worker) = Coordinator::start().await?;
    peer.offer(1, 11)?;
    received(&mut worker, 11).await?;
    peer.send(Payload::Cancel(1))?;
    peer.offer(2, 11)?;
    peer.offer(3, 12)?;
    cancelled(&mut worker).await?;
    received(&mut worker, 11).await?;
    received(&mut worker, 12).await?;
    peer.send(Payload::Cancel(1))?;
    peer.send(Payload::Expire(1))?;
    peer.send(Payload::Expire(2))?;
    expired(&mut worker, 11).await?;
    ensure!(worker.return_batch(vec![outcome(12)]), "sibling lost");
    ensure!(timeout(LIMIT, peer.result()).await?? == 3, "wrong lease");
    Ok(())
}

#[test]
fn invalid_telemetry_is_rejected() -> Result<()> {
    let valid = wire::peer(&node("worker"));
    for (inflight, active_rate, utilization) in [
        (5, 0.0, 0.0),
        (0, f64::INFINITY, 0.0),
        (0, -0.01, 0.0),
        (0, 0.0, f64::NAN),
        (0, 0.0, 1.01),
    ] {
        let invalid = protocol::Peer {
            utilization,
            active_rate,
            inflight,
            ..valid.clone()
        };
        ensure!(wire::node(invalid).is_err(), "accepted invalid telemetry");
    }
    Ok(())
}
