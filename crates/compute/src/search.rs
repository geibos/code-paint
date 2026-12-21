use crate::{
    cpu::{self, Lane, Team},
    gpu,
    limits::{Limits, MAX_THREADS, memory_kib},
};
use anyhow::{Context as _, Result, anyhow, ensure};
use model::{Challenge, Outcome, Profile, Work};
use std::iter;
use std::{
    collections::HashSet,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// Completed nonce searches. Device counters exclude warm-up, checks and discarded GPU outputs.
#[derive(Debug, Default)]
pub struct Execution {
    /// One result per input, in input order, including partial work after cancellation.
    pub outcomes: Vec<Outcome>,
    /// Number of successful CPU search evaluations, including fallback work.
    pub cpu_hashes: u64,
    /// Number of accepted GPU search evaluations (a submission can finish after a hit).
    pub gpu_hashes: u64,
    /// Device failure that required switching to CPU for this assignment.
    pub warning: Option<String>,
}

/// Live counters for one assignment. Reads share the final report's per-pixel
/// counters; neither device needs an extra atomic increment per hash.
#[derive(Default)]
pub struct Progress {
    pixels: OnceLock<Vec<Counts>>,
    measurements: Option<Box<Measurements>>,
}

#[derive(Default)]
struct Measurements {
    setup: OnceLock<Duration>,
    join: OnceLock<Duration>,
    device: OnceLock<gpu::DeviceTimes>,
}

/// Host wall times for a completed diagnostic pass. CPU lanes may run concurrently.
#[derive(Clone, Copy, Debug, Default)]
pub struct Timings {
    /// Assignment setup and CPU lane launch, excluding device initialization.
    pub setup: Duration,
    /// Waiting for CPU lanes after the calling thread finishes its work.
    pub join: Duration,
    /// Synchronous accelerator calls, including transfers and waits.
    pub gpu_host: Duration,
    /// Subset of `gpu_host` spent waiting for completion or synchronous readback.
    pub gpu_wait: Duration,
    /// Search submissions, before any splitting by the driver backend.
    pub gpu_calls: u32,
}

struct Counts {
    kib: u32,
    cpu: AtomicU32,
    gpu: AtomicU32,
}

impl Progress {
    /// Enable diagnostic timing for this assignment only.
    #[must_use]
    pub fn timed() -> Self {
        Self {
            measurements: Some(Box::default()),
            ..Self::default()
        }
    }

    /// Read host timings after a timed execution with a nonempty assignment.
    #[must_use]
    pub fn timings(&self) -> Option<Timings> {
        let measurements = self.measurements.as_ref()?;
        let device = measurements.device.get().copied().unwrap_or_default();
        Some(Timings {
            setup: *measurements.setup.get()?,
            join: *measurements.join.get()?,
            gpu_host: device.host,
            gpu_wait: device.wait,
            gpu_calls: device.calls,
        })
    }

    /// Completed CPU hashes, accepted GPU hashes and their total cost in KiB.
    /// Each pixel has at most 4,096 attempts; a batch has at most 64 pixels.
    #[must_use]
    pub fn counts(&self) -> (u64, u64, u64) {
        let mut cpu = 0_u64;
        let mut gpu = 0_u64;
        let mut units = 0_u64;
        if let Some(pixels) = self.pixels.get() {
            for pixel in pixels {
                let host = u64::from(pixel.cpu.load(Ordering::Relaxed));
                let device = u64::from(pixel.gpu.load(Ordering::Relaxed));
                cpu = cpu.saturating_add(host);
                gpu = gpu.saturating_add(device);
                let hashes = host.saturating_add(device);
                units = units.saturating_add(hashes.saturating_mul(u64::from(pixel.kib)));
            }
        }
        (cpu, gpu, units)
    }

    fn begin(&self, work: &[Work]) -> Result<&[Counts]> {
        ensure!(work.len() <= 64, "Too many work items");
        let pixels = work
            .iter()
            .map(|task| Counts {
                kib: task.challenge.kib,
                cpu: AtomicU32::new(0),
                gpu: AtomicU32::new(0),
            })
            .collect();
        ensure!(self.pixels.set(pixels).is_ok(), "Progress already used");
        self.pixels
            .get()
            .map(Vec::as_slice)
            .context("Missing progress")
    }
}

/// Evaluate a bounded assignment on the calling thread and scoped CPU workers.
/// Checks cancellation between CPU hashes and between GPU submissions.
///
/// # Errors
/// Returns an error for an invalid assignment, reused progress tracker, insufficient
/// memory or CPU failure. A failed accelerator is reported in [`Execution::warning`]
/// and its work replayed on CPU.
pub fn execute(
    profile: &Profile,
    work: &[Work],
    cancel: &AtomicBool,
    progress: &Progress,
) -> Result<Execution> {
    let control = (cancel, progress);
    if !profile.gpu {
        gpu::release();
        return run(profile, work, control, gpu::dispatch);
    }
    if !work.is_empty()
        && !cancel.load(Ordering::Acquire)
        && let Err(err) = gpu::prepare(cancel)
    {
        // Warm up the accelerator and check its digests before CPU workers start.
        let fallback = Profile {
            threads: profile.threads.max(1),
            ..Profile::default()
        };
        let mut report = run(&fallback, work, control, gpu::dispatch)?;
        report.warning = (!cancel.load(Ordering::Acquire)).then(|| gpu::fallback(&err));
        return Ok(report);
    }
    accelerated(profile, work, cancel, progress)
}

fn accelerated(
    profile: &Profile,
    work: &[Work],
    cancel: &AtomicBool,
    progress: &Progress,
) -> Result<Execution> {
    let mut device = progress
        .measurements
        .as_ref()
        .map(|_| gpu::DeviceTimes::default());
    let report = run(profile, work, (cancel, progress), |challenge, inputs| {
        gpu::search(challenge, inputs, cancel, device.as_mut())
    });
    if let (Some(measurements), Some(times)) = (&progress.measurements, device) {
        let _ = measurements.device.set(times);
    }
    report
}

type Dispatch<'call> = dyn FnMut(&Challenge, &[[u8; 15]]) -> Result<cpu::Digests> + 'call;

pub(super) fn run(
    profile: &Profile,
    work: &[Work],
    (cancel, progress): (&AtomicBool, &Progress),
    mut dispatch: impl FnMut(&Challenge, &[[u8; 15]]) -> Result<cpu::Digests>,
) -> Result<Execution> {
    ensure!(
        profile.threads <= MAX_THREADS && (profile.gpu || profile.threads > 0),
        "Invalid compute profile"
    );
    let timing = progress
        .measurements
        .as_deref()
        .map(|probe| (probe, Instant::now()));
    let slots = assignments(work, progress)?;
    let warning = if !cancel.load(Ordering::Acquire)
        && let Some(max_cost) = work.iter().map(|task| task.challenge.kib).max()
    {
        let limits = Limits::new(profile.threads, max_cost, memory_kib())?;
        let plan = Plan::new(&slots, cancel, limits, timing);
        plan.start(profile.gpu.then_some(&mut dispatch))?
    } else {
        None
    };
    Ok(finish(slots, warning))
}

fn finish(slots: Vec<Slot<'_>>, warning: Option<String>) -> Execution {
    let mut report = Execution {
        warning,
        ..Execution::default()
    };
    report.outcomes = slots
        .into_iter()
        .map(|slot| slot.finish(&mut report))
        .collect();
    report
}

fn assignments<'work>(work: &'work [Work], progress: &'work Progress) -> Result<Vec<Slot<'work>>> {
    let pixels = progress.begin(work)?;
    let mut seen = HashSet::with_capacity(work.len());
    work.iter()
        .zip(pixels)
        .map(|(task, counts)| {
            cpu::validate_work(task)?;
            ensure!(seen.insert(task.id), "Duplicate work ID: {}", task.id);
            Ok(Slot {
                task,
                next: AtomicU32::new(0),
                found: OnceLock::new(),
                counts,
            })
        })
        .collect()
}

struct Slot<'work> {
    task: &'work Work,
    next: AtomicU32,
    found: OnceLock<u64>,
    counts: &'work Counts,
}

impl Slot<'_> {
    // Counters publish no data. OnceLock publishes the hit; the final thread join
    // synchronizes all counts. Reservation is not evidence of a completed hash.
    fn reserve(&self) -> Option<Attempt<'_>> {
        if self.found.get().is_some() || self.next.load(Ordering::Relaxed) >= self.task.attempts {
            return None;
        }
        // At most one racing overrun per lane, bounded by 4096 + 256 + one device.
        let offset = self.next.fetch_add(1, Ordering::Relaxed);
        if offset >= self.task.attempts {
            return None;
        }
        Some(Attempt {
            slot: self,
            nonce: self.task.start.checked_add(u64::from(offset))?,
        })
    }

    fn finish(self, report: &mut Execution) -> Outcome {
        let cpu = self.counts.cpu.load(Ordering::Relaxed);
        let gpu = self.counts.gpu.load(Ordering::Relaxed);
        report.cpu_hashes = report.cpu_hashes.saturating_add(u64::from(cpu));
        report.gpu_hashes = report.gpu_hashes.saturating_add(u64::from(gpu));
        Outcome {
            generation: self.task.generation,
            id: self.task.id,
            nonce: self.found.into_inner(),
            hashes: cpu.saturating_add(gpu),
        }
    }
}

#[derive(Clone, Copy)]
struct Attempt<'work> {
    slot: &'work Slot<'work>,
    nonce: u64,
}

impl Attempt<'_> {
    const fn input(self) -> [u8; 15] {
        cpu::message(self.slot.task.pixel, self.nonce)
    }

    fn record(self) {
        let _ = self.slot.found.set(self.nonce);
    }

    fn compute(self, cpu: &mut Lane<'_>) -> Result<()> {
        let challenge = &self.slot.task.challenge;
        let digest = cpu.hash(challenge, &self.input())?;
        let _ = self.slot.counts.cpu.fetch_add(1, Ordering::Relaxed);
        if cpu::matches(&digest, challenge.bits) {
            self.record();
        }
        Ok(())
    }
}

type Timing<'work> = Option<(&'work Measurements, Instant)>;
type Lanes<'scope> = Vec<thread::ScopedJoinHandle<'scope, Result<()>>>;

struct Plan<'work> {
    slots: &'work [Slot<'work>],
    cancel: &'work AtomicBool,
    limits: Limits,
    team: Team,
    timing: Timing<'work>,
}

impl<'work> Plan<'work> {
    fn new(
        slots: &'work [Slot<'work>],
        cancel: &'work AtomicBool,
        limits: Limits,
        timing: Timing<'work>,
    ) -> Self {
        Self {
            slots,
            cancel,
            limits,
            team: Team::default(),
            timing,
        }
    }

    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire)
    }

    fn next(&self) -> Option<Attempt<'work>> {
        self.slots.iter().find_map(Slot::reserve)
    }

    fn start(&self, dispatch: Option<&mut Dispatch<'_>>) -> Result<Option<String>> {
        let mut pending = Vec::new();
        if dispatch.is_some() {
            let total: u32 = self.slots.iter().map(|slot| slot.task.attempts).sum();
            let first_max = if self.limits.threads > 0 {
                total.div_ceil(2)
            } else {
                total
            };
            self.reserve_batch(&mut pending, usize::try_from(first_max)?);
        }
        let failure = self.schedule(dispatch, &mut pending)?;
        if let Some(err) = failure {
            // Replay only after joining CPU lanes, respecting even a one-thread cap.
            self.cpu_lane(0, pending)
                .with_context(|| format!("CPU fallback after GPU failure: {err:#}"))?;
            return Ok(Some(gpu::fallback(&err)));
        }
        Ok(None)
    }

    // The calling thread owns the device, including EGL's thread-bound context.
    fn schedule(
        &self,
        dispatch: Option<&mut Dispatch<'_>>,
        pending: &mut Vec<Attempt<'work>>,
    ) -> Result<Option<anyhow::Error>> {
        let on_caller = usize::from(dispatch.is_none());
        let workers = self.limits.threads.saturating_sub(on_caller);
        thread::scope(|scope| {
            let mut lanes = Vec::with_capacity(workers);
            for (index, first) in iter::from_fn(|| self.next()).take(workers).enumerate() {
                let builder = thread::Builder::new();
                lanes.push(builder.spawn_scoped(scope, move || self.cpu_lane(index, [first]))?);
            }
            if let Some((probe, start)) = self.timing {
                let _ = probe.setup.set(start.elapsed());
            }
            let warning = if let Some(device) = dispatch {
                self.drive(device, pending).err()
            } else {
                self.cpu_lane(workers, [])?;
                None
            };
            self.join(lanes)?;
            Ok(warning)
        })
    }

    fn join(&self, lanes: Lanes<'_>) -> Result<()> {
        let joining = self.timing.map(|(probe, _)| (probe, Instant::now()));
        for lane in lanes {
            lane.join()
                .map_err(|_panic| anyhow!("CPU worker panicked"))??;
        }
        if let Some((probe, start)) = joining {
            let _ = probe.join.set(start.elapsed());
        }
        Ok(())
    }

    fn cpu_lane(
        &self,
        index: usize,
        reserved: impl IntoIterator<Item = Attempt<'work>>,
    ) -> Result<()> {
        let mut cpu = self.team.lane(index);
        let remaining = self
            .slots
            .iter()
            .flat_map(|slot| iter::from_fn(|| slot.reserve()));
        for attempt in reserved.into_iter().chain(remaining) {
            if self.cancelled() {
                return Ok(());
            }
            if attempt.slot.found.get().is_none() {
                attempt.compute(&mut cpu)?;
            }
        }
        Ok(())
    }

    fn reserve_batch(&self, pending: &mut Vec<Attempt<'work>>, maximum: usize) {
        pending.clear();
        let Some(first) = self.next() else {
            return;
        };
        let challenge = first.slot.task.challenge;
        let size = self.limits.batch(challenge.kib).min(maximum);
        pending.reserve(size);
        pending.push(first);
        // A dispatch has one salt and memory cost. Difficulty is checked per pixel.
        let matching = self
            .slots
            .iter()
            .filter(|slot| compatible(slot.task.challenge, challenge))
            .flat_map(|slot| iter::from_fn(|| slot.reserve()));
        pending.extend(matching.take(size.saturating_sub(1)));
    }

    fn drive(&self, device: &mut Dispatch<'_>, pending: &mut Vec<Attempt<'work>>) -> Result<()> {
        let mut verifier = self.team.lane(0);
        let mut inputs = Vec::new();
        while let Some(first) = pending.first()
            && !self.cancelled()
        {
            inputs.clear();
            inputs.extend(pending.iter().copied().map(Attempt::input));
            let digests = device(&first.slot.task.challenge, &inputs)?;
            self.accept(pending, &digests, &mut verifier)?;
            self.reserve_batch(pending, usize::MAX);
        }
        Ok(())
    }

    fn accept(
        &self,
        pending: &[Attempt<'work>],
        digests: &[[u8; 32]],
        verifier: &mut Lane<'_>,
    ) -> Result<()> {
        let (completed, unsent) = pending
            .split_at_checked(digests.len())
            .context("Oversized GPU output")?;
        ensure!(
            unsent.is_empty() || self.cancelled(),
            "Incomplete GPU output"
        );
        let hits = self.check(completed, digests, verifier)?;
        // Commit only after checking this submission: a partial failure must be replayable.
        for attempt in completed {
            let _ = attempt.slot.counts.gpu.fetch_add(1, Ordering::Relaxed);
        }
        for hit in hits {
            hit.record();
        }
        Ok(())
    }

    fn check(
        &self,
        pending: &[Attempt<'work>],
        digests: &[[u8; 32]],
        verifier: &mut Lane<'_>,
    ) -> Result<Vec<Attempt<'work>>> {
        let mut hits: Vec<Attempt<'_>> = Vec::new();
        for (index, (&attempt, digest)) in pending.iter().zip(digests).enumerate() {
            if self.cancelled() {
                break;
            }
            let task = attempt.slot.task;
            let winner = cpu::matches(digest, task.challenge.bits)
                && attempt.slot.found.get().is_none()
                && hits.last().is_none_or(|hit| hit.slot.task.id != task.id);
            if index == 0 || winner {
                let expected = verifier.hash(&task.challenge, &attempt.input())?;
                ensure!(expected == *digest, "GPU digest mismatch at input {index}");
            }
            if winner {
                hits.push(attempt);
            }
        }
        Ok(hits)
    }
}

fn compatible(left: Challenge, right: Challenge) -> bool {
    left.kib == right.kib && left.epoch == right.epoch
}
