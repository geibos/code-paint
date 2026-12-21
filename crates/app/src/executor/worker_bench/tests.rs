use super::{Case, FULL, Sample, measure, work};
use crate::executor::Executor;
use anyhow::{Result, ensure};
use compute::Execution;
use model::{Outcome, Profile, WINDOW};
use std::time::Duration;

const TINY: Case = Case {
    points: 1,
    depth: WINDOW,
    attempts: 1,
};

#[tokio::test]
async fn drains_all_slots_without_counting_the_warmup() -> Result<()> {
    let mut executor = Executor::new()?;
    executor.timed = true;
    let profile = Profile {
        threads: 1,
        ..Profile::default()
    };
    let _warm = measure(&mut executor, &profile, TINY, Duration::ZERO).await?;
    let measured = measure(&mut executor, &profile, TINY, Duration::ZERO).await?;
    ensure!(
        measured.batches == 4 && measured.cpu == 4 && measured.gpu == 0,
        "counted stale or unfinished batches"
    );
    ensure!(
        !executor.busy() && measured.wall >= measured.active,
        "pass did not fully drain"
    );
    Ok(())
}

#[test]
fn a_single_batch_has_no_measured_gap() -> Result<()> {
    let sample = Sample {
        wall: Duration::from_secs(4),
        batches: 1,
        ..Sample::default()
    };
    let mut report = Vec::new();
    sample.print_wall(&mut report)?;
    ensure!(
        String::from_utf8(report)?.contains("mean gap N/A"),
        "no pair of batches"
    );
    Ok(())
}

#[test]
fn rejects_partial_misses_and_invalid_winners() -> Result<()> {
    let case = Case { points: 1, ..FULL };
    let mut report = partial_miss(case)?;
    ensure!(
        Sample::default().accept(case, &report).is_err(),
        "accepted a partial miss"
    );
    let mut sample = Sample::default();
    for outcome in &mut report.outcomes {
        outcome.nonce = Some(u64::MAX);
    }
    ensure!(
        sample
            .accept(case, &report)
            .and_then(|()| sample.verify(case))
            .is_err(),
        "accepted a nonce outside the assignment"
    );
    Ok(())
}

fn partial_miss(case: Case) -> Result<Execution> {
    let task = work(1, case.attempts)?;
    Ok(Execution {
        cpu_hashes: 1,
        outcomes: vec![Outcome {
            id: task.id,
            generation: task.generation,
            hashes: 1,
            nonce: None,
        }],
        ..Execution::default()
    })
}
