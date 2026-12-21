use crate::{
    cpu::{Lane, Team, matches, message},
    gpu,
};
use anyhow::{Context as _, Result, anyhow, ensure};
use model::{Challenge, Pixel};
use std::{
    hint::black_box,
    io,
    sync::{
        OnceLock,
        mpsc::{SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

pub(super) const COST: u32 = 1_024;
const WINDOW: Duration = Duration::from_millis(160);
const TRIAL: Challenge = Challenge {
    epoch: *b"calibrate canvas",
    bits: 8,
    kib: COST,
};

#[derive(Clone, Copy, Default)]
pub(super) struct Rates {
    pub threads: usize,
    pub cpu: f64,
    pub gpu: f64,
}

impl Rates {
    pub(super) fn total(self) -> f64 {
        self.cpu + self.gpu
    }
}

const fn pixel(lane: u16) -> Pixel {
    Pixel {
        x: lane,
        y: 37,
        rgb: [0x17, 0xbc, 0x5d],
    }
}

fn cpu_trial(
    lane: usize,
    warm: SyncSender<()>,
    clock: &OnceLock<Instant>,
    mut cpu: Lane<'_>,
) -> Result<u32> {
    let example = pixel(u16::try_from(lane)?);
    let _ = black_box(cpu.hash(&TRIAL, &message(example, u64::MAX))?);
    warm.send(())?;
    drop(warm);
    let start = clock.wait();
    let mut count = 0_u32;
    while start.elapsed() < WINDOW {
        let _ = black_box(cpu.hash(&TRIAL, &message(example, u64::from(count)))?);
        count = count.saturating_add(1);
    }
    Ok(count)
}

fn submit(inputs: &mut [[u8; 15]], nonce: u32, verifier: &mut Lane<'_>) -> Result<()> {
    for (sequence, input) in (u64::from(nonce)..).zip(inputs.iter_mut()) {
        *input = message(pixel(1_000), sequence);
    }
    let digests = gpu::dispatch(&TRIAL, inputs)?;
    ensure!(digests.len() == inputs.len(), "Incomplete GPU sample");
    // One pixel per trial batch: verify the first digest and the first hit,
    // borrowing the same CPU lane used by the production scheduler.
    for (index, (input, digest)) in inputs.iter().zip(digests).enumerate() {
        let hit = matches(&digest, TRIAL.bits);
        if index == 0 || hit {
            ensure!(
                verifier.hash(&TRIAL, input)? == digest,
                "GPU calibration digest mismatch"
            );
        }
        if hit {
            break;
        }
    }
    Ok(())
}

fn gpu_trial(inputs: &mut [[u8; 15]], start: Instant, verifier: &mut Lane<'_>) -> Result<u32> {
    let batch = u32::try_from(inputs.len())?;
    let mut count = 0_u32;
    while batch != 0 && start.elapsed() < WINDOW {
        submit(inputs, count, verifier)?;
        count = count.saturating_add(batch);
    }
    Ok(count)
}

type Lanes<'scope> = Vec<thread::ScopedJoinHandle<'scope, Result<u32>>>;

// No barrier with an unchangeable participant count: a failed spawn or warm-up
// must not strand the other lanes. Each successful worker drops its ready sender
// before waiting for the shared start; failed workers drop theirs on return.
fn start_lanes<'scope, 'env: 'scope>(
    scope: &'scope thread::Scope<'scope, 'env>,
    threads: usize,
    clock: &'scope OnceLock<Instant>,
    team: &'scope Team,
) -> Result<Lanes<'scope>> {
    let (ready, warmed) = sync_channel(threads);
    let lanes: io::Result<Vec<_>> = (0..threads)
        .map(|index| {
            let signal = ready.clone();
            thread::Builder::new().spawn_scoped(scope, move || {
                cpu_trial(index, signal, clock, team.lane(index))
            })
        })
        .collect();
    drop(ready);
    let count = warmed.into_iter().count();
    let _ = clock.get_or_init(Instant::now);
    let workers = lanes.context("Starting calibration workers")?;
    ensure!(count == threads, "CPU calibration warm-up failed");
    Ok(workers)
}

fn collect(lanes: Lanes<'_>, gpu_count: u32, start: Instant) -> Result<Rates> {
    let threads = lanes.len();
    let mut cpu_count = 0_u32;
    for lane in lanes {
        let count = lane
            .join()
            .map_err(|_panic| anyhow!("Calibration worker panicked"))??;
        cpu_count = cpu_count.saturating_add(count);
    }
    let secs = start.elapsed().as_secs_f64();
    ensure!(
        secs > 0.0 && (cpu_count > 0 || gpu_count > 0),
        "Empty calibration sample"
    );
    Ok(Rates {
        threads,
        cpu: f64::from(cpu_count) / secs,
        gpu: f64::from(gpu_count) / secs,
    })
}

pub(super) fn measure(threads: usize, batch: usize) -> Result<Rates> {
    let mut inputs = vec![[0; 15]; batch];
    let team = Team::default();
    let mut verifier = team.lane(0);
    if batch > 0 {
        submit(&mut inputs, u32::MAX, &mut verifier)?;
    }
    let clock = OnceLock::new();
    thread::scope(|scope| {
        let lanes = start_lanes(scope, threads, &clock, &team)?;
        let start = *clock.wait();
        let gpu_count = gpu_trial(&mut inputs, start, &mut verifier)?;
        collect(lanes, gpu_count, start)
    })
}
