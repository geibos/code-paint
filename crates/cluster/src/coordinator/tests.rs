use super::*;
use crate::DEAD;

#[tokio::test(start_paused = true)]
async fn delayed_heartbeat_survives_wifi_jitter() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(8);
    let mut worker = Worker::new(output);
    worker.tick(&Node::default())?;
    let (ping, _) = receiver.try_recv()??;
    let Some(Payload::Ping(token)) = ping.payload else {
        anyhow::bail!("no heartbeat");
    };
    time::advance(Duration::from_secs(7)).await;
    worker.tick(&Node::default())?;
    worker.heartbeat.pong(token)?;
    ensure!(worker.heartbeat.rtt_ms() >= 7000.0, "lost original ping");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn congested_output_defers_pong_and_skips_stats() -> Result<()> {
    let (output, mut receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.cancel()?;
    let request = wire::frame(&worker.session, Payload::Ping(91));
    let _ = worker.receive("worker", request)?;
    worker.tick(&Node::default())?;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(true))),
        "lost cancellation"
    );
    time::advance(HEARTBEAT).await;
    worker.tick(&Node::default())?;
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
    worker.tick(&Node::default())?;
    let (probe, _) = receiver.try_recv()??;
    ensure!(matches!(probe.payload, Some(Payload::Ping(_))), "lost ping");
    Ok(())
}

fn engine() -> Engine {
    Engine {
        shared: Arc::default(),
        local: Node::default(),
        events: mpsc::channel(1).0,
        commands: mpsc::channel(1).1,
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
    let engine = engine();
    pool.broadcast(&engine, Broadcast::Cancel).await;
    let _ = receiver.try_recv()??;
    pool.broadcast(&engine, Broadcast::Heartbeat).await;
    let (cancel, _) = receiver.try_recv()??;
    ensure!(
        cancel.session == session.as_ref(),
        "retargeted cancellation"
    );
    ensure!(
        matches!(cancel.payload, Some(Payload::Cancel(true))),
        "lost cancellation"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn permanently_full_output_expires_without_a_phantom_ping() -> Result<()> {
    let (output, _receiver) = mpsc::channel(1);
    let mut worker = Worker::new(output);
    worker.cancel()?;
    worker.tick(&Node::default())?;
    ensure!(worker.heartbeat.pong(1).is_err(), "accepted an unsent ping");
    time::advance(DEAD).await;
    ensure!(worker.tick(&Node::default()).is_err(), "peer stuck forever");
    Ok(())
}
