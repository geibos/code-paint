use crate::{
    cpu, gpu,
    limits::{self, Limits},
    sample::{self, Rates},
};
use anyhow::{Result, ensure};
use model::Profile;
use std::{
    env::consts::{ARCH, OS},
    io::{self, Write},
};
use sysinfo::{Cpu, CpuRefreshKind, System};

/// Identify the local processor, verified accelerator and compute implementation.
/// This probes the native device; explicit CPU-only runs should use [`calibrate`] directly.
#[must_use]
pub fn fingerprint() -> String {
    identity(&processor(), gpu::probe().ok().as_deref())
}

fn processor() -> String {
    let mut host = System::new();
    host.refresh_cpu_list(CpuRefreshKind::nothing());
    let model = host.cpus().first().map_or(ARCH, Cpu::brand).trim();
    limits::device_label(model.to_owned())
}

fn identity(cpu: &str, device: Option<&str>) -> String {
    let build = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    format!(
        "compute-{}-v2/{build}/{OS}/{ARCH}/{cpu}/{}/{}",
        env!("CARGO_PKG_VERSION"),
        limits::parallelism(),
        device.unwrap_or("CPU")
    )
}

/// Select the fastest measured CPU + GPU combination within the CPU thread cap.
///
/// CPU-only and GPU-only measurements are baselines, not competing hybrid profiles.
/// Disabling the GPU avoids initializing its drivers. The caller persists the profile.
///
/// # Errors
/// Returns an error for an invalid thread limit or if the CPU reference cannot run.
/// An unavailable or incorrect GPU instead produces a CPU profile with a warning.
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "Shared CLI API takes the GPU flag"
)]
pub fn calibrate(threads: Option<usize>, allow_gpu: bool) -> Result<Profile> {
    compare(
        resources(threads)?,
        allow_gpu.then_some(gpu::name),
        &mut io::sink(),
        sample::measure,
    )
}

/// Print local synthetic measurements and the winning configuration to stdout.
///
/// # Errors
/// Returns a calibration error (see [`calibrate`]) or an output error.
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "Shared CLI API takes the GPU flag"
)]
pub fn benchmark(threads: Option<usize>, allow_gpu: bool) -> Result<()> {
    let mut output = io::stdout().lock();
    writeln!(
        output,
        "Canvas Argon2id, {} KiB per hash, t=1 p=1 (local only)",
        sample::COST
    )?;
    let probe: Option<Probe> = allow_gpu.then_some(gpu::name);
    let best = compare(resources(threads)?, probe, &mut output, sample::measure)?;
    if let Some(warning) = best.warning {
        writeln!(output, "{warning}")?;
    }
    writeln!(
        output,
        "Best: {} CPU threads, GPU {}, {:.1} H/s ({})",
        best.threads,
        best.gpu,
        best.cpu_hps + best.gpu_hps,
        best.device
    )?;
    Ok(())
}

fn candidates(maximum: usize) -> Vec<usize> {
    let mut counts = vec![
        1,
        maximum.div_ceil(2),
        maximum.saturating_mul(3).div_ceil(5),
        maximum.saturating_mul(4).div_ceil(5),
        maximum,
    ];
    counts.dedup();
    counts
}

fn trials(
    counts: &[usize],
    batch: usize,
    output: &mut impl Write,
    measure: &impl Fn(usize, usize) -> Result<Rates>,
) -> Result<Rates> {
    let mut best = Rates::default();
    let gpu_only = (batch > 0).then_some(0);
    for threads in gpu_only.into_iter().chain(counts.iter().copied()) {
        let rate = measure(threads, batch)?;
        writeln!(
            output,
            "CPU {threads:>3}: {:>9.1} H/s  GPU: {:>9.1} H/s  total: {:>9.1} H/s",
            rate.cpu,
            rate.gpu,
            rate.total()
        )?;
        let complete = threads > 0 && rate.cpu > 0.0 && (batch == 0 || rate.gpu > 0.0);
        if complete && rate.total() > best.total() {
            best = rate;
        }
    }
    ensure!(best.threads > 0, "No complete calibration sample");
    Ok(best)
}

fn resources(threads: Option<usize>) -> Result<Limits> {
    let logical = limits::parallelism();
    let cap = threads.unwrap_or(logical);
    ensure!(
        (1..=limits::MAX_THREADS).contains(&cap),
        "CPU thread limit must be 1..=256"
    );
    cpu::self_check()?;
    Limits::new(cap.min(logical), sample::COST, limits::memory_kib())
}

type Probe = fn() -> Result<String>;

pub(super) fn compare(
    limits: Limits,
    probe: Option<Probe>,
    output: &mut impl Write,
    measure: impl Fn(usize, usize) -> Result<Rates>,
) -> Result<Profile> {
    let counts = candidates(limits.threads);
    let processor_name = processor();
    writeln!(output, "CPU: {processor_name} (self-check passed)")?;
    let cpu_only = trials(&counts, 0, output, &measure)?;
    let warning = match probe.map(|detect| detect()) {
        Some(Ok(name)) => {
            let batch = device_batch(&name, limits, output)?;
            match trials(&counts, batch, output, &measure) {
                Ok(best) => return Ok(profile(best, processor_name, Some(name), None)),
                Err(err) if err.is::<io::Error>() => return Err(err),
                Err(err) => Some(gpu::fallback(&err)),
            }
        }
        Some(Err(err)) => Some(gpu::fallback(&err)),
        None => {
            gpu::release();
            None
        }
    };
    Ok(profile(cpu_only, processor_name, None, warning))
}

fn device_batch(name: &str, limits: Limits, output: &mut impl Write) -> io::Result<usize> {
    let batch = limits.batch(sample::COST);
    writeln!(
        output,
        "GPU: {name} (full digest self-check passed, batch {batch})"
    )?;
    Ok(batch)
}

fn profile(
    best: Rates,
    processor_name: String,
    device: Option<String>,
    warning: Option<String>,
) -> Profile {
    Profile {
        threads: best.threads,
        gpu: device.is_some(),
        cpu_hps: best.cpu,
        gpu_hps: best.gpu,
        fingerprint: identity(&processor_name, device.as_deref()),
        device: device.unwrap_or(processor_name),
        warning,
    }
}
