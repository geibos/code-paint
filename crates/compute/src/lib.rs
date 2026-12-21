//! Local Canvas proof-of-work executors. No credentials or external requests are involved.

mod calibrate;
mod cpu;
mod gpu;
mod limits;
mod sample;
mod search;

pub use calibrate::{benchmark, calibrate, fingerprint};
pub use cpu::verify;
pub use search::{Execution, Progress, Timings, execute};

#[cfg(target_os = "macos")]
#[expect(
    unsafe_code,
    reason = "Metal ABI and mapped buffers are isolated in this backend"
)]
mod metal;
#[cfg(target_os = "linux")]
#[expect(
    unsafe_code,
    reason = "EGL and OpenGL calls are isolated in this backend"
)]
#[path = "gl.rs"]
mod opengl;

#[cfg(test)]
mod tests;
