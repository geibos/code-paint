#[cfg(target_os = "macos")]
use crate::metal::Gpu;
#[cfg(target_os = "linux")]
use crate::opengl::Gpu;
use crate::{cpu, limits};
use anyhow::{Context as _, Result, ensure};
use model::Challenge;
use std::{
    cell::RefCell,
    sync::atomic::{AtomicBool, Ordering},
};

// EGL contexts must stay on the thread that made them current. Keep just one
// validated device on each dedicated compute thread, never send it to a CPU lane.
thread_local! {
    static DEVICE: RefCell<Option<Gpu>> = const { RefCell::new(None) };
}

fn open(cancel: &AtomicBool) -> Result<Gpu> {
    let mut device = Gpu::new()?;
    let inputs = [*b"abcdefghijklmn!", [0; 15], [0xff; 15]];
    for (epoch, kib) in [(*b"0123456789abcdef", 64), (*b"fedcba9876543210", 1_024)] {
        let challenge = Challenge {
            epoch,
            bits: 9,
            kib,
        };
        let reference = cpu::hash_batch(&challenge, &inputs)?;
        let actual = device.hash_until(&challenge, &inputs, || cancel.load(Ordering::Acquire))?;
        ensure!(
            !cancel.load(Ordering::Acquire),
            "GPU initialization cancelled"
        );
        ensure!(reference == actual, "GPU self-check failed at {kib} KiB");
    }
    Ok(device)
}

fn with_device<T>(cancel: &AtomicBool, operation: impl FnOnce(&mut Gpu) -> Result<T>) -> Result<T> {
    DEVICE.with(|cache| {
        let mut current = cache
            .try_borrow_mut()
            .context("GPU already in use on this thread")?;
        if current.is_none() {
            *current = Some(open(cancel)?);
        }
        let outcome = operation(current.as_mut().context("Missing GPU device")?);
        if outcome.is_err() {
            *current = None;
        }
        outcome
    })
}

#[cfg(test)]
#[path = "gpu_tests.rs"]
mod tests;

// A cache lookup can return a saved CPU profile without ever calling calibrate.
pub(super) fn probe() -> Result<String> {
    let active = DEVICE.with_borrow(Option::is_some);
    let model = name();
    if !active {
        release();
    }
    model
}

pub(super) fn name() -> Result<String> {
    with_device(&AtomicBool::new(false), |device| {
        Ok(limits::device_label(device.name()))
    })
}

pub(super) fn fallback(err: &anyhow::Error) -> String {
    // Discard a device that completed its command but failed digest verification.
    // A subsequent manual calibration must open and check it from scratch.
    release();
    limits::metadata(format!("GPU unavailable; using CPU: {err:#}"), 2_048)
}

pub(super) fn release() {
    DEVICE.with_borrow_mut(|cache| *cache = None);
}

pub(super) fn prepare(cancel: &AtomicBool) -> Result<()> {
    with_device(cancel, |_| Ok(()))
}

pub(super) fn search(
    challenge: &Challenge,
    inputs: &[[u8; 15]],
    cancel: &AtomicBool,
) -> Result<cpu::Digests> {
    with_device(cancel, |device| {
        device.hash_until(challenge, inputs, || cancel.load(Ordering::Acquire))
    })
}

pub(super) fn dispatch(challenge: &Challenge, inputs: &[[u8; 15]]) -> Result<cpu::Digests> {
    with_device(&AtomicBool::new(false), |device| {
        device.hash_batch(challenge, inputs)
    })
}
