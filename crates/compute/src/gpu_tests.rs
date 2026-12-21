use super::{DEVICE, name};
use crate::calibrate;
use anyhow::{Result, ensure};

#[test]
#[ignore = "requires a hardware compute device"]
fn selecting_cpu_releases_native_buffers() -> Result<()> {
    let _ = crate::fingerprint();
    ensure!(
        DEVICE.with_borrow(Option::is_none),
        "a cache lookup retained a GPU context"
    );
    let _ = name()?;
    ensure!(DEVICE.with_borrow(Option::is_some), "device did not open");
    let profile = calibrate(Some(1), false)?;
    ensure!(!profile.gpu, "unexpected accelerator");
    ensure!(
        DEVICE.with_borrow(Option::is_none),
        "CPU profile retained GPU memory"
    );
    Ok(())
}
