use super::*;
use crate::{DEAD, HEARTBEAT, tests::work};
use std::future::ready;
use tokio::time;

#[tokio::test(start_paused = true)]
async fn delayed_heartbeat_survives_wifi_jitter() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(8);
    let mut worker = Worker::new(output);
    worker.tick()?;
    let (ping, _) = receiver.try_recv()??;
    let Some(Payload::Ping(token)) = ping.payload else {
        anyhow::bail!("no heartbeat");
    };
    time::advance(Duration::from_secs(7)).await;
    worker.tick()?;
    worker.heartbeat.pong(token)?;
    ensure!(worker.heartbeat.rtt_ms() >= 7000.0, "lost original ping");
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

type Deliveries = mpsc::Receiver<Delivery>;

fn engine() -> (Engine, Deliveries) {
    let (events, receiver) = mpsc::channel(1);
    let engine = Engine {
        shared: Arc::default(),
        local: Node::default(),
        events,
    };
    (engine, receiver)
}

#[tokio::test]
async fn cancellation_waits_for_output_space_without_retiring_the_session() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let worker = Worker::new(output);
    ensure!(worker.send(Payload::Ping(7))?, "missing initial ping");
    let session = Arc::clone(&worker.session);
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    let (mut engine, _) = engine();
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
    let (mut engine, _full) = engine();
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

fn undelivered(delivery: Delivery) -> Result<()> {
    let Delivery::Event(event) = delivery else {
        anyhow::bail!("missing rejection")
    };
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
    let (mut engine, mut receiver) = engine();
    pool.dispatch(&mut engine, pending).await;
    undelivered(receiver.try_recv()?)?;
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
    let (mut engine, mut receiver) = engine();
    let shared = Arc::clone(&engine.shared);
    let events = engine.events.clone();
    let held = events.try_reserve()?;
    let message = pool.message(&mut engine, "worker".into(), Some(Ok(frame)));
    tokio::pin!(message);
    tokio::select! { biased; ()=&mut message=>anyhow::bail!("lost pull"), ()=ready(())=>() }
    drop(held);
    time::timeout(HEARTBEAT, message).await?;
    let Delivery::Pull(demand) = receiver.try_recv()? else {
        anyhow::bail!("missing demand")
    };
    let Some(Event::Pull { slots: 3, .. }) = demand.current(&shared) else {
        anyhow::bail!("lost pull")
    };
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn permanently_full_output_expires_without_a_phantom_ping() -> Result<()> {
    let (output, _receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.cancel();
    worker.tick()?;
    ensure!(worker.heartbeat.pong(1).is_err(), "accepted an unsent ping");
    time::advance(DEAD).await;
    ensure!(worker.tick().is_err(), "peer stuck forever");
    Ok(())
}
