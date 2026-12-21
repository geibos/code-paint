use super::{Journal, Saved};
use anyhow::{Context as _, Result, ensure};
use model::Pixel;
use std::{path::Path, sync::mpsc::sync_channel, thread, time::Duration};
use storage::{Checkpoint, Mark, Store};
use tokio::runtime::{Builder, Runtime};

fn journal() -> Result<Journal> {
    let mut store = Store::open(Path::new(":memory:"))?;
    let saved = Checkpoint {
        pixels: vec![Pixel::default()],
        ..Checkpoint::default()
    };
    store.replace(&saved, false)?;
    Journal::new(store)
}

async fn acknowledge(writer: &mut Journal) -> Result<()> {
    let done = writer.next().await.context("missing transaction")??;
    let _saved = writer.accept(done)?;
    Ok(())
}

#[tokio::test]
async fn progress_counts_changes_not_distinct_pixels_or_settings() -> Result<()> {
    let mut writer = journal()?;
    writer.author("first");
    writer.record(vec![(0, Mark::Pending), (0, Mark::Accepted)], Vec::new())?;
    acknowledge(&mut writer).await?;
    writer.record(vec![(0, Mark::Matched)], Vec::new())?;
    acknowledge(&mut writer).await?;
    writer.author("second");
    acknowledge(&mut writer).await?;
    writer.start(|store| {
        store.finish()?;
        Ok(Saved::Cleared)
    })?;
    acknowledge(&mut writer).await?;
    let stats = writer.stats();
    ensure!(stats.transactions == 2, "only progress batches");
    ensure!(stats.failures == 0, "all writes committed");
    ensure!(stats.rows == 3 && stats.max_rows == 2, "all marks counted");
    ensure!(stats.last_rows == 1, "preserve the last progress batch");
    Ok(())
}

#[tokio::test]
async fn failed_batch_is_measured_at_acknowledgement_without_losing_the_store() -> Result<()> {
    let mut writer = journal()?;
    writer.author("rolled back");
    writer.record(vec![(0, Mark::Pending), (1, Mark::Accepted)], Vec::new())?;
    let done = writer.next().await.context("failed batch")??;
    ensure!(writer.stats().transactions == 0, "not yet acknowledged");
    ensure!(writer.accept(done).is_err(), "invalid checkpoint index");
    let stats = writer.stats();
    ensure!(
        stats.transactions == 1 && stats.failures == 1,
        "failed attempt"
    );
    ensure!(stats.rows == 2 && stats.last_rows == 2, "attempted marks");
    ensure!(stats.service_ms[0] > 0.0, "include rollback time");
    let store = writer.idle()?;
    let (_, marks) = store.load()?.context("original checkpoint")?;
    ensure!(marks == [Mark::Open], "failed intent must not be durable");
    ensure!(store.get::<String>("author")?.is_none(), "atomic settings");
    Ok(())
}

fn queue_behind_blocker(runtime: &Runtime, writer: &mut Journal) -> Result<()> {
    let (started, ready) = sync_channel(1);
    let (release, wait) = sync_channel(1);
    let deadline = Duration::from_secs(5);
    let blocker = runtime.spawn_blocking(move || -> Result<()> {
        started.send(())?;
        wait.recv_timeout(deadline)?;
        Ok(())
    });
    ready.recv_timeout(deadline)?;
    let _entered = runtime.enter();
    writer.record(vec![(0, Mark::Pending)], Vec::new())?;
    // The gate enforces ordering; sleep only injects a lower bound on the wait.
    thread::sleep(Duration::from_millis(4));
    release.send(())?;
    runtime.block_on(blocker)??;
    Ok(())
}

#[test]
fn blocking_pool_backlog_and_delayed_ack_are_separate_from_sqlite() -> Result<()> {
    let runtime = Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()?;
    let mut writer = journal()?;
    queue_behind_blocker(&runtime, &mut writer)?;
    let done = runtime.block_on(writer.next()).context("progress")??;
    thread::sleep(Duration::from_millis(8));
    let _saved = writer.accept(done)?;
    let stats = writer.stats();
    ensure!(
        stats.queue_ms[0] >= 3.0,
        "time before blocking worker entry"
    );
    ensure!(stats.delivery_ms[0] >= 7.0, "time until coordinator ack");
    Ok(())
}

#[tokio::test]
async fn reset_discards_old_pass_timings_but_not_outstanding_writes() -> Result<()> {
    let mut writer = journal()?;
    writer.record(vec![(1, Mark::Pending)], Vec::new())?;
    ensure!(acknowledge(&mut writer).await.is_err(), "invalid mark");
    writer.record(vec![(0, Mark::Pending)], Vec::new())?;
    writer.reset_stats();
    acknowledge(&mut writer).await?;
    let stats = writer.stats();
    ensure!(stats.transactions == 0 && stats.failures == 0, "old pass");
    ensure!(stats.rows == 0 && stats.max_rows == 0, "old marks");
    for series in [stats.queue_ms, stats.service_ms, stats.delivery_ms] {
        ensure!(
            series.into_iter().all(|millis| millis == 0.0),
            "old timings"
        );
    }
    let (_, marks) = writer.idle()?.load()?.context("checkpoint")?;
    ensure!(marks == [Mark::Pending], "reset must not cancel the write");
    Ok(())
}
