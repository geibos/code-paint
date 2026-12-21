use super::*;
use crate::{DEAD, HEARTBEAT};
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
    let _ = worker.receive("worker", request)?;
    worker.tick()?;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(0))),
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

fn engine() -> Engine {
    Engine {
        shared: Arc::default(),
        local: Node::default(),
        events: mpsc::channel(1).0,
    }
}

#[tokio::test]
async fn cancellation_waits_for_output_space_without_retiring_the_session() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let worker = Worker::new(output);
    ensure!(worker.send(Payload::Ping(7))?, "missing initial ping");
    let session = Arc::clone(&worker.session);
    let mut pool = Pool::default();
    let _ = pool.workers.insert("worker".into(), worker);
    let mut engine = engine();
    pool.cancel(&mut engine.local);
    let _ = receiver.try_recv()??;
    pool.broadcast(&mut engine, Tick::Heartbeat).await;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        cancel.session == session.as_ref(),
        "retargeted cancellation"
    );
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(0))),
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
            matches!(frame.payload, Some(Payload::Cancel(0))),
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
    let mut engine = engine();
    let (events, _full) = mpsc::channel(1);
    events.try_send(Event::Conflict(true).into())?;
    engine.events = events;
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
