use super::*;
use crate::{DEAD, HEARTBEAT, Link, tests::work};
use std::future::ready;
use tokio::{task::JoinSet, time};

fn answer_probe(worker: &Worker, frame: &protocol::Frame) -> Result<protocol::Frame> {
    let Some(Payload::Ping(token)) = frame.payload else {
        anyhow::bail!("missing ping");
    };
    Ok(wire::frame(&worker.session, Payload::Pong(token)))
}

#[tokio::test(start_paused = true)]
async fn delayed_heartbeat_survives_wifi_jitter() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(8);
    let mut worker = Worker::new(output);
    worker.tick()?;
    let (probe, _) = receiver.try_recv()??;
    let reply = answer_probe(&worker, &probe)?;
    time::advance(Duration::from_secs(7)).await;
    worker.tick()?;
    let (mut engine, mut link) = engine(8);
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    pool.message(&mut engine, "worker".into(), Some(Ok(reply)))
        .await;
    let Some(Event::Heartbeat { node, rtt }) = time::timeout(HEARTBEAT, link.recv()).await? else {
        anyhow::bail!("missing heartbeat sample");
    };
    ensure!(node == "worker", "wrong worker ID");
    ensure!(rtt == Duration::from_secs(7), "lost original ping");
    repeated_measurements(&mut pool, &mut engine, &mut link).await
}

async fn repeated_measurements(
    pool: &mut Pool,
    engine: &mut Engine,
    link: &mut Link,
) -> Result<()> {
    let node = Node {
        id: "worker".into(),
        name: "worker".into(),
        ..Node::default()
    };
    for _ in 0..2 {
        let worker = pool.workers.get("worker").context("worker lost")?;
        let stats = wire::frame(&worker.session, Payload::Stats(wire::peer(&node)));
        pool.message(engine, "worker".into(), Some(Ok(stats))).await;
        let Some(Event::Stats(peer)) = time::timeout(HEARTBEAT, link.recv()).await? else {
            anyhow::bail!("repeated a heartbeat instead of refreshing measurements");
        };
        ensure!(peer.rtt_ms >= 7000.0, "lost RTT for scheduling");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn congested_output_defers_pong_and_skips_stats() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.cancel();
    let request = wire::frame(&worker.session, Payload::Ping(91));
    let _ = worker.receive("worker", request, 0)?;
    worker.tick()?;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(1))),
        "lost cancellation"
    );
    time::advance(HEARTBEAT).await;
    worker.tick()?;
    let (reply, _) = receiver.try_recv()??;
    ensure!(
        matches!(reply.payload, Some(Payload::Pong(91))),
        "lost pong"
    );
    Ok(())
}

#[test]
fn one_free_slot_prioritizes_probe_over_measurements() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.tick()?;
    let (probe, _) = receiver.try_recv()??;
    ensure!(matches!(probe.payload, Some(Payload::Ping(_))), "lost ping");
    Ok(())
}

fn engine(capacity: usize) -> (Engine, Link) {
    let (events, receiver) = mpsc::channel(capacity);
    let engine = Engine {
        shared: Arc::default(),
        local: Node::default(),
        events,
    };
    let link = Link {
        events: receiver,
        sessions: BTreeMap::new(),
        replies: Weak::new(),
        offers: None,
        tasks: JoinSet::new(),
        shared: Arc::clone(&engine.shared),
    };
    (engine, link)
}

#[tokio::test(start_paused = true)]
async fn pong_does_not_block_on_a_full_event_queue() -> Result<()> {
    let (mut engine, mut link) = engine(1);
    engine.events.try_send(Event::Conflict(true).into())?;
    let (output, mut frames) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.tick()?;
    let (probe, _) = frames.try_recv()??;
    let reply = answer_probe(&worker, &probe)?;
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    let message = pool.message(&mut engine, "worker".into(), Some(Ok(reply)));
    time::timeout(HEARTBEAT, message).await?;
    drop(engine);
    ensure!(
        matches!(link.recv().await, Some(Event::Conflict(true))) && link.recv().await.is_none(),
        "heartbeat displaced a reliable event"
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_waits_for_output_space_without_retiring_the_session() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let worker = Worker::new(output);
    ensure!(worker.send(Payload::Ping(7))?, "missing initial ping");
    let session = Arc::clone(&worker.session);
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    let (mut engine, _) = engine(1);
    pool.cancel(&mut engine.local);
    let _ = receiver.try_recv()??;
    pool.broadcast(&mut engine, Tick::Heartbeat).await;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        cancel.session == session.as_ref(),
        "retargeted cancellation"
    );
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(1))),
        "lost cancellation"
    );
    Ok(())
}

fn congested(pool: &mut Pool, identity: &str) -> Result<impl Future<Output = Result<()>> + use<>> {
    let (output, mut receiver) = mpsc::channel(1);
    let worker = Worker::new(output);
    ensure!(worker.send(Payload::Ping(7))?, "could not occupy output");
    let _ = pool.workers.insert(identity.into(), worker);
    Ok(async move {
        let _ = receiver.try_recv()??;
        let (frame, _) = receiver.recv().await.context("worker lost")??;
        ensure!(
            matches!(frame.payload, Some(Payload::Cancel(1))),
            "lost cancel"
        );
        Ok(())
    })
}

#[tokio::test(start_paused = true)]
async fn cancel_wakes_on_first_writable_peer_while_events_stay_full() -> Result<()> {
    let mut pool = Pool::default();
    let _blocked = congested(&mut pool, "first")?;
    let second = congested(&mut pool, "second")?;
    let (mut engine, _full) = engine(1);
    engine.events.try_send(Event::Conflict(true).into())?;
    engine.shared.epoch.store(1, Ordering::Release);
    engine.shared.cancelled.notify_one();
    let delivery = pool.emit(&mut engine, Event::Conflict(false));
    tokio::pin!(delivery);
    tokio::select! { biased; ()=&mut delivery=>anyhow::bail!("lost event"), ()=ready(())=>() }
    tokio::select! {
        ()=&mut delivery=>anyhow::bail!("dropped event"),
        result=time::timeout(HEARTBEAT, second)=>result?,
    }
}

fn offer(worker: &Worker) -> Result<Offer> {
    Ok(Offer {
        node: "worker".into(),
        session: Arc::downgrade(&worker.session),
        epoch: 0,
        batch: vec![work(31), work(32)],
        until: Instant::now()
            .checked_add(DEAD)
            .context("deadline")?
            .into_std(),
    })
}

fn undelivered(event: Event) -> Result<()> {
    ensure!(
        matches!(event, Event::Undelivered {node, batch} if node == "worker" && batch.generation == 9 && batch.first == 31),
        "wrong rejected batch"
    );
    Ok(())
}

#[tokio::test]
async fn congested_assignment_is_undelivered_and_retriable_without_spending_a_lease() -> Result<()>
{
    let (output, mut frames) = mpsc::channel(1);
    let held = output.try_reserve()?;
    let worker = Worker::new(output.clone());
    let pending = offer(&worker)?;
    let retry = offer(&worker)?;
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    let (mut engine, mut link) = engine(1);
    pool.dispatch(&mut engine, pending).await;
    let event = time::timeout(HEARTBEAT, link.recv()).await?;
    undelivered(event.context("missing rejection")?)?;
    drop(held);
    pool.dispatch(&mut engine, retry).await;
    let (frame, _) = frames.try_recv()??;
    ensure!(
        matches!(frame.payload, Some(Payload::Assign(batch)) if batch.lease == 1),
        "retry lost"
    );
    Ok(())
}

fn requesting(pool: &mut Pool) -> protocol::Frame {
    let worker = Worker::new(mpsc::channel(1).0);
    let request = protocol::Pull {
        slots: 3,
        after_cancel: 0,
    };
    let frame = wire::frame(&worker.session, Payload::Pull(request));
    let _ = pool.workers.insert("worker".into(), worker);
    frame
}

#[tokio::test(start_paused = true)]
async fn pull_waits_for_event_capacity_instead_of_being_dropped_like_stats() -> Result<()> {
    let mut pool = Pool::default();
    let frame = requesting(&mut pool);
    let (mut engine, mut link) = engine(1);
    let events = engine.events.clone();
    let held = events.try_reserve()?;
    let message = pool.message(&mut engine, "worker".into(), Some(Ok(frame)));
    tokio::pin!(message);
    tokio::select! { biased; ()=&mut message=>anyhow::bail!("lost pull"), ()=ready(())=>() }
    time::advance(Duration::from_millis(13)).await;
    drop(held);
    time::timeout(HEARTBEAT, message).await?;
    time::advance(Duration::from_millis(6)).await;
    let Some((Event::Pull { slots: 3, .. }, delay)) =
        time::timeout(HEARTBEAT, link.recv_timed()).await?
    else {
        anyhow::bail!("lost pull")
    };
    ensure!(delay == Duration::from_millis(19), "excluded backpressure");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelling_timed_receive_after_a_filtered_pull_preserves_the_next_event() -> Result<()> {
    let (mut engine, mut link) = engine(2);
    let mut pool = Pool::default();
    let frame = requesting(&mut pool);
    pool.message(&mut engine, "worker".into(), Some(Ok(frame)))
        .await;
    engine.shared.blocked.store(true, Ordering::Release);
    tokio::select! {
        biased;
        _=link.recv_timed()=>anyhow::bail!("delivered a cancelled pull"),
        ()=ready(())=>(),
    }
    engine.shared.blocked.store(false, Ordering::Release);
    time::advance(HEARTBEAT).await;
    pool.emit(&mut engine, Event::Conflict(false)).await;
    drop(engine);
    let Some((Event::Conflict(false), wait)) = link.recv_timed().await else {
        anyhow::bail!("cancelled receive lost control event");
    };
    ensure!(wait.is_zero(), "cancelled receive tainted delivery");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timed_receive_skips_superseded_pulls_without_reordering() -> Result<()> {
    let (mut engine, mut link) = engine(3);
    let mut pool = Pool::default();
    let frame = requesting(&mut pool);
    pool.message(&mut engine, "worker".into(), Some(Ok(frame.clone())))
        .await;
    time::advance(Duration::from_millis(30)).await;
    pool.emit(&mut engine, Event::Conflict(false)).await;
    time::advance(Duration::from_millis(5)).await;
    pool.message(&mut engine, "worker".into(), Some(Ok(frame)))
        .await;
    drop(engine);
    let (control, delay) = link.recv_timed().await.context("missing control")?;
    ensure!(matches!(control, Event::Conflict(false)), "stale pull");
    ensure!(delay == Duration::from_millis(5), "stale timestamp");
    let (event, wait) = link.recv_timed().await.context("missing pull")?;
    ensure!(matches!(event, Event::Pull { slots: 3, .. }), "bad pull");
    ensure!(wait.is_zero(), "reused earlier timestamp");
    ensure!(link.recv_timed().await.is_none(), "duplicate event");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn permanently_full_output_expires_without_a_phantom_ping() -> Result<()> {
    let (output, _receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.cancel();
    worker.tick()?;
    ensure!(
        worker.heartbeat.pong(1, "worker").is_err(),
        "accepted an unsent ping"
    );
    time::advance(DEAD).await;
    ensure!(worker.tick().is_err(), "peer stuck forever");
    Ok(())
}
