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
        "compute-{}-v1/{build}/{OS}/{ARCH}/{cpu}/{}/{}",
        env!("CARGO_PKG_VERSION"),
        limits::parallelism(),
        device.unwrap_or("CPU")
    )
}

/// Select the fastest measured local profile, with an optional CPU thread cap.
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
    compare(threads, allow_gpu.then_some(gpu::name), &mut io::sink())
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
    let best = compare(threads, allow_gpu.then_some(gpu::name), &mut output)?;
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

fn trials(counts: &[usize], batch: usize, output: &mut impl Write) -> Result<Rates> {
    let mut best = Rates::default();
    let gpu_only = (batch > 0).then_some(0);
    for threads in gpu_only.into_iter().chain(counts.iter().copied()) {
        let rate = sample::measure(threads, batch)?;
        writeln!(
            output,
            "CPU {threads:>3}: {:>9.1} H/s  GPU: {:>9.1} H/s  total: {:>9.1} H/s",
            rate.cpu,
            rate.gpu,
            rate.total()
        )?;
        if rate.total() > best.total() {
            best = rate;
        }
    }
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
    threads: Option<usize>,
    probe: Option<Probe>,
    output: &mut impl Write,
) -> Result<Profile> {
    let limits = resources(threads)?;
    let counts = candidates(limits.threads);
    let processor_name = processor();
    writeln!(output, "CPU: {processor_name} (self-check passed)")?;
    let best = trials(&counts, 0, output)?;
    let mut profile = cpu_profile(best, processor_name);
    if let Some(detect) = probe {
        match detect() {
            Ok(name) => compare_accelerated(&mut profile, name, limits, output)?,
            Err(err) => profile.warning = Some(gpu::fallback(&err)),
        }
    }
    if !profile.gpu {
        gpu::release();
    }
    Ok(profile)
}

fn cpu_profile(best: Rates, processor_name: String) -> Profile {
    Profile {
        threads: best.threads,
        cpu_hps: best.cpu,
        fingerprint: identity(&processor_name, None),
        device: processor_name,
        ..Profile::default()
    }
}

fn compare_accelerated(
    profile: &mut Profile,
    name: String,
    limits: Limits,
    output: &mut impl Write,
) -> Result<()> {
    let batch = limits.batch(sample::COST);
    profile.fingerprint = identity(&profile.device, Some(&name));
    writeln!(
        output,
        "GPU: {name} (full digest self-check passed, batch {batch})"
    )?;
    match trials(&candidates(limits.threads), batch, output) {
        Ok(best) if best.total() > profile.cpu_hps => {
            profile.device = name;
            profile.gpu = true;
            profile.threads = best.threads;
            profile.cpu_hps = best.cpu;
            profile.gpu_hps = best.gpu;
        }
        Ok(_) => (),
        Err(err) if err.is::<io::Error>() => return Err(err),
        Err(err) => profile.warning = Some(gpu::fallback(&err)),
    }
    Ok(())
}
