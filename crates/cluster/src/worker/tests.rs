use super::*;
use std::future::ready;

#[tokio::test(start_paused = true)]
async fn pull_survives_a_cancelled_reservation_and_sends_only_the_latest_depth() -> Result<()> {
    let replies = Replies::default();
    let (output, mut receiver) = mpsc::channel(1);
    let held = output.try_reserve()?;
    for slots in [4, 0] {
        ensure!(replies.pull(slots), "could not replace a pending request");
        tokio::select! {
            biased;
            _=replies.send_ready(&output, "worker", 7)=>anyhow::bail!("lost request"),
            ()=ready(())=>(),
        }
    }
    drop(held);
    timeout(HEARTBEAT, replies.send_ready(&output, "worker", 7)).await??;
    let Payload::Pull(sent) = wire::payload(receiver.try_recv()?, "worker")? else {
        anyhow::bail!("missing pull")
    };
    ensure!(sent.slots == 0 && sent.after_cancel == 7, "stale request");
    Ok(())
}
