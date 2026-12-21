//! Feed the production executor locally. Only the synthetic producer and consumer replace LAN.
use super::{Completion, Executor, Flight};
use crate::Options;
use anyhow::{Context as _, Result, bail, ensure};
use compute::{Execution, Timings};
use model::{BatchKey, Challenge, Outcome, Pixel, Profile, WINDOW, Work};
use num_traits::ToPrimitive as _;
use std::{
    io::{self, Write},
    sync::Arc,
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

const CHALLENGE: Challenge = Challenge {
    epoch: *b"worker benchmark",
    bits: 8,
    kib: 1_024,
};
const SAMPLE: Duration = Duration::from_secs(4);
const FULL: Case = Case {
    points: 16,
    depth: 1,
    attempts: 1_u32 << CHALLENGE.bits,
};
// Bound the list of proofs kept for independent validation after timing stops.
const MAX_BATCHES: u32 = 4_096;

#[derive(Clone, Copy)]
struct Case {
    points: u32,
    depth: usize,
    attempts: u32,
}

// Number points continuously so grouping the same stream differently does not change its inputs.
fn work(number: u32, attempts: u32) -> Result<Work> {
    Ok(Work {
        generation: 1,
        id: u64::from(number),
        pixel: Pixel {
            x: u16::try_from(number & 1_023)?,
            y: u16::try_from(number >> 10)?,
            rgb: [0x17, 0xbc, 0x5d],
        },
        start: u64::from(number) << 20,
        attempts,
        challenge: CHALLENGE,
    })
}

type Hit = (u32, u64);

#[derive(Default)]
struct Sample {
    wall: Duration,
    active: Duration,
    feed: Duration,
    gaps: Duration,
    last_stop: Option<Instant>,
    timings: Timings,
    batches: u32,
    issued: u32,
    points: u32,
    cpu: u64,
    gpu: u64,
    hits: Vec<Hit>,
}

impl Sample {
    fn outcome(&mut self, attempts: u32, outcome: &Outcome) -> Result<()> {
        self.points = self.points.saturating_add(1);
        ensure!(
            outcome.generation == 1 && outcome.id == u64::from(self.points),
            "Unexpected result identity"
        );
        ensure!(
            (1..=attempts).contains(&outcome.hashes),
            "Invalid hash count"
        );
        if let Some(nonce) = outcome.nonce {
            self.hits.push((self.points, nonce));
        } else {
            ensure!(outcome.hashes == attempts, "Incomplete worker search");
        }
        Ok(())
    }

    fn accept(&mut self, case: Case, report: &Execution) -> Result<()> {
        if let Some(warning) = &report.warning {
            bail!("Device changed during benchmark: {warning}");
        }
        ensure!(
            report.outcomes.len() == usize::try_from(case.points)?,
            "Incomplete batch"
        );
        let mut hashes = 0_u64;
        for outcome in &report.outcomes {
            self.outcome(case.attempts, outcome)?;
            hashes = hashes.saturating_add(u64::from(outcome.hashes));
        }
        ensure!(
            hashes == report.cpu_hashes.saturating_add(report.gpu_hashes),
            "Device counts disagree with results"
        );
        self.cpu = self.cpu.saturating_add(report.cpu_hashes);
        self.gpu = self.gpu.saturating_add(report.gpu_hashes);
        self.batches = self.batches.saturating_add(1);
        Ok(())
    }

    // Verification must not compete with the timed executor for a CPU lane.
    fn verify(&self, case: Case) -> Result<()> {
        for &(number, nonce) in &self.hits {
            ensure!(
                compute::verify(&work(number, case.attempts)?, nonce),
                "Invalid worker proof"
            );
        }
        Ok(())
    }

    fn record(&mut self, start: Instant, stop: Instant, times: Timings) {
        if let Some(previous) = self.last_stop.replace(stop) {
            self.gaps = self
                .gaps
                .saturating_add(start.saturating_duration_since(previous));
        }
        self.active = self
            .active
            .saturating_add(stop.saturating_duration_since(start));
        self.timings.setup = self.timings.setup.saturating_add(times.setup);
        self.timings.join = self.timings.join.saturating_add(times.join);
        self.timings.gpu_host = self.timings.gpu_host.saturating_add(times.gpu_host);
        self.timings.gpu_wait = self.timings.gpu_wait.saturating_add(times.gpu_wait);
        self.timings.gpu_calls = self.timings.gpu_calls.saturating_add(times.gpu_calls);
    }

    fn print(&self) -> Result<()> {
        let mut output = io::stdout().lock();
        writeln!(
            output,
            "  {} batches, {} points, {} verified hits",
            self.batches,
            self.points,
            self.hits.len()
        )?;
        self.print_wall(&mut output)?;
        self.print_stages(&mut output)
    }

    fn print_wall(&self, output: &mut impl Write) -> Result<()> {
        let secs = self.wall.as_secs_f64();
        ensure!(secs > 0.0, "Empty measurement");
        let cpu = self.cpu.to_f64().context("CPU count")? / secs;
        let gpu = self.gpu.to_f64().context("GPU count")? / secs;
        write!(
            output,
            "  wall {:.1} ms, occupied {:.1} ms ({:.2}%), idle {:.2} ms, mean gap ",
            millis(self.wall),
            millis(self.active),
            100.0 * self.active.as_secs_f64() / secs,
            millis(self.wall.saturating_sub(self.active))
        )?;
        self.print_gap(output)?;
        writeln!(
            output,
            "  CPU {cpu:.1} H/s, GPU {gpu:.1} H/s, total {:.1} H/s (wall)",
            cpu + gpu
        )?;
        Ok(())
    }

    fn print_gap(&self, output: &mut impl Write) -> io::Result<()> {
        match self.batches.saturating_sub(1) {
            0 => writeln!(output, "N/A"),
            pairs => writeln!(output, "{:.3} ms", millis(self.gaps) / f64::from(pairs)),
        }
    }

    fn print_stages(&self, output: &mut impl Write) -> Result<()> {
        let times = self.timings;
        writeln!(
            output,
            "  prepare/enqueue {:.2} ms, setup/spawn {:.2} ms, CPU join tail {:.2} ms",
            millis(self.feed),
            millis(times.setup),
            millis(times.join)
        )?;
        writeln!(
            output,
            "  GPU calls {}, host {:.2} ms incl. wait/readback {:.2} ms, other host {:.2} ms",
            times.gpu_calls,
            millis(times.gpu_host),
            millis(times.gpu_wait),
            millis(times.gpu_host.saturating_sub(times.gpu_wait))
        )?;
        Ok(())
    }

    fn enqueue(&mut self, executor: &mut Executor, profile: &Profile, case: Case) -> Result<()> {
        let feeding = Instant::now();
        let until = feeding
            .checked_add(Duration::from_secs(60))
            .context("Benchmark lease overflow")?;
        let first = self.issued.saturating_mul(case.points).saturating_add(1);
        let batch = (first..first.saturating_add(case.points))
            .map(|number| work(number, case.attempts))
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            executor.dispatch(profile, batch, until),
            "Executor rejected batch"
        );
        self.feed = self.feed.saturating_add(feeding.elapsed());
        self.issued = self.issued.saturating_add(1);
        Ok(())
    }

    fn observe(&mut self, flight: &Flight) -> Result<()> {
        self.record(
            *flight.started.get().context("Batch never started")?,
            *flight.stopped.get().context("Batch never stopped")?,
            flight
                .progress
                .timings()
                .context("Missing worker timings")?,
        );
        Ok(())
    }

    async fn receive(&mut self, executor: &mut Executor, case: Case) -> Result<()> {
        let Some(Completion::Computed { key, batch, run }) = executor.events.recv().await else {
            bail!("Worker stopped before returning a batch");
        };
        let report = run?;
        let flight = executor
            .submitted
            .iter()
            .find(|pending| Arc::ptr_eq(&key, &pending.key))
            .context("Unknown worker completion")?;
        ensure!(
            report.outcomes.first().map(BatchKey::from) == Some(batch),
            "Wrong worker batch"
        );
        self.observe(flight)?;
        ensure!(executor.finish(&key), "Batch cancelled");
        self.accept(case, &report)
    }
}

fn millis(time: Duration) -> f64 {
    time.as_secs_f64() * 1_000.0
}

async fn measure(
    executor: &mut Executor,
    profile: &Profile,
    case: Case,
    duration: Duration,
) -> Result<Sample> {
    let mut sample = Sample::default();
    let start = Instant::now();
    // Always fill the initial window; stop replenishing at the cutoff, then drain it.
    for _ in 0..case.depth {
        sample.enqueue(executor, profile, case)?;
    }
    while sample.batches < sample.issued {
        sample.receive(executor, case).await?;
        if sample.issued < MAX_BATCHES && start.elapsed() < duration {
            sample.enqueue(executor, profile, case)?;
        }
    }
    sample.wall = start.elapsed();
    sample.verify(case)?;
    Ok(sample)
}

async fn calibrate(executor: &mut Executor, options: &Options) -> Result<Profile> {
    executor.calibrate(options.threads, !options.no_gpu, None);
    ensure!(executor.calibrating(), "Unable to start worker calibration");
    let Some(Completion::Calibrated(probe)) = executor.events.recv().await else {
        bail!("Worker stopped during calibration");
    };
    executor.calibrated();
    probe
}

fn describe(profile: &Profile) -> Result<()> {
    if let Some(warning) = &profile.warning {
        writeln!(io::stderr(), "{warning}")?;
    }
    writeln!(
        io::stdout(),
        "Local worker: {} CPU threads, GPU {} ({}), {} bits, {} KiB",
        profile.threads,
        profile.gpu,
        profile.device,
        CHALLENGE.bits,
        CHALLENGE.kib
    )?;
    writeln!(
        io::stdout(),
        "Warm-up excluded; {} s feed + drain. Host times overlap; not physical GPU utilization.",
        SAMPLE.as_secs()
    )?;
    Ok(())
}

pub(crate) async fn run(options: &Options) -> Result<()> {
    let mut executor = Executor::new()?;
    executor.timed = true;
    let profile = calibrate(&mut executor, options).await?;
    describe(&profile)?;
    let _ = measure(&mut executor, &profile, FULL, Duration::ZERO).await?;
    for (points, depth) in [(1, 1), (FULL.points, 1), (FULL.points, WINDOW)] {
        let case = Case {
            points,
            depth,
            ..FULL
        };
        writeln!(io::stdout(), "{points} points x depth {depth}:")?;
        measure(&mut executor, &profile, case, SAMPLE)
            .await?
            .print()?;
    }
    Ok(())
}
