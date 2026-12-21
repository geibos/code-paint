//! Metal backend for public Canvas messages. No keys or passwords enter this code.
//! One owner submits and waits synchronously before reusing its buffers.

use std::{ptr::NonNull, slice, time::Duration};

use anyhow::{Context as _, Result, anyhow, ensure};
use model::Challenge;
use objc2::{
    rc::{Retained, autoreleasepool},
    runtime::ProtocolObject,
};
use objc2_foundation::NSString;
use objc2_metal::{
    MTLBuffer, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder as _, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLComputePipelineState, MTLCreateSystemDefaultDevice, MTLDevice,
    MTLGPUFamily, MTLLibrary, MTLResourceOptions, MTLSize,
};

use crate::{cpu, gpu, limits};

// objc2-metal requires CoreGraphics for MTLCreateSystemDefaultDevice.
// This block links the system framework without declaring any foreign functions.
#[link(name = "CoreGraphics", kind = "framework")]
unsafe extern "C" {}

const SOURCE: &str = concat!(
    include_str!("../shaders/hash.metal"),
    "\n",
    include_str!("../shaders/fill.metal")
);
const LANES: usize = 32;

type Device = Retained<ProtocolObject<dyn MTLDevice>>;
type Queue = Retained<ProtocolObject<dyn MTLCommandQueue>>;
type Library = Retained<ProtocolObject<dyn MTLLibrary>>;
type Buffer = Retained<ProtocolObject<dyn MTLBuffer>>;
type Pipeline = Retained<ProtocolObject<dyn MTLComputePipelineState>>;
type Command = Retained<ProtocolObject<dyn MTLCommandBuffer>>;
type Encoder = Retained<ProtocolObject<dyn MTLComputeCommandEncoder>>;
type Digests = Vec<[u8; 32]>;
type Readback<'batch> = (&'batch mut Digests, Option<&'batch mut Duration>);

/// A compiled set of kernels and reusable, device-local scratch storage.
pub(super) struct Gpu {
    device: Device,
    queue: Queue,
    kernels: Kernels,
    staging: Buffer,
    scratch_limit: usize,
    scratch: Option<Buffer>,
}

struct Kernels {
    first: Pipeline,
    populate: Pipeline,
    last: Pipeline,
}

// Exclusive access to the CPU-visible mapping until the command finishes.
struct Dispatch<'batch> {
    command: Command,
    challenge: &'batch Challenge,
    scratch: &'batch Buffer,
    staging: &'batch mut Buffer,
}

fn compile(device: &Device, library: &Library, name: &str) -> Result<Pipeline> {
    let function = library
        .newFunctionWithName(&NSString::from_str(name))
        .with_context(|| format!("Missing Metal kernel {name}"))?;
    let state = device
        .newComputePipelineStateWithFunction_error(&function)
        .map_err(|err| anyhow!("Metal pipeline {name}: {}", err.localizedDescription()))?;
    validate_threadgroup(
        state.threadExecutionWidth(),
        state.maxTotalThreadsPerThreadgroup(),
    )?;
    Ok(state)
}

fn load_kernels(device: &Device) -> Result<Kernels> {
    let library = device
        .newLibraryWithSource_options_error(&NSString::from_str(SOURCE), None)
        .map_err(|err| anyhow!("Metal shader compilation: {}", err.localizedDescription()))?;
    Ok(Kernels {
        first: compile(device, &library, "first")?,
        populate: compile(device, &library, "populate")?,
        last: compile(device, &library, "last_hash")?,
    })
}

fn validate_threadgroup(width: usize, max_threads: usize) -> Result<()> {
    ensure!(
        width == LANES && max_threads >= LANES,
        "Metal requires {LANES} SIMD lanes, device width {width}, pipeline limit {max_threads}"
    );
    Ok(())
}

fn batch_capacity(challenge: &Challenge, count: usize, limit: usize) -> Result<usize> {
    cpu::validate(challenge)?;
    ensure!(count <= limits::MAX_BATCH, "Metal batch too large: {count}");
    let capacity = (limit >> 10)
        .checked_div(usize::try_from(challenge.kib)?)
        .context("Invalid Metal memory cost")?;
    ensure!(
        count == 0 || capacity != 0,
        "Metal memory budget {} KiB cannot fit one {} KiB input",
        limit >> 10,
        challenge.kib
    );
    Ok(count.min(capacity))
}

const fn grid(width: usize) -> MTLSize {
    MTLSize {
        width,
        height: 1,
        depth: 1,
    }
}

impl Gpu {
    /// Load the built-in kernels on Apple Silicon, rejecting incompatible devices.
    pub(super) fn new() -> Result<Self> {
        autoreleasepool(|_| {
            let device = MTLCreateSystemDefaultDevice().context("No Metal device available")?;
            // Apple7 (M1) and later support nonuniform dispatch and SIMD shuffles.
            ensure!(
                device.supportsFamily(MTLGPUFamily::Apple7),
                "Metal requires Apple Silicon"
            );
            Self::from_device(device)
        })
    }

    fn from_device(device: Device) -> Result<Self> {
        let queue = device.newCommandQueue().context("No Metal command queue")?;
        let kernels = load_kernels(&device)?;
        let options = MTLResourceOptions::StorageModeShared;
        let staging = device
            .newBufferWithLength_options(32 * limits::MAX_BATCH, options)
            .context("Metal staging buffer allocation failed")?;
        let scratch_limit = device
            .maxBufferLength()
            .min(usize::try_from(device.recommendedMaxWorkingSetSize())? >> 2);
        Ok(Self {
            device,
            queue,
            kernels,
            staging,
            scratch_limit,
            scratch: None,
        })
    }

    /// The system-provided name for calibration and diagnostics.
    pub(super) fn name(&self) -> String {
        autoreleasepool(|_| self.device.name().to_string())
    }

    /// Return complete digests in input order or fail the whole batch.
    pub(super) fn hash_batch(
        &mut self,
        challenge: &Challenge,
        inputs: &[[u8; 15]],
    ) -> Result<Digests> {
        self.hash_until((challenge, inputs), || false, None)
    }

    /// Report only complete commands when cancellation interrupts a split batch.
    pub(super) fn hash_until(
        &mut self,
        (challenge, inputs): gpu::Inputs<'_>,
        mut cancelled: impl FnMut() -> bool,
        mut wait: Option<&mut Duration>,
    ) -> Result<Digests> {
        let budget = self
            .scratch_limit
            .min(usize::try_from(limits::memory_kib())? << 10);
        let capacity = batch_capacity(challenge, inputs.len(), budget)?;
        let mut outputs = Vec::with_capacity(inputs.len());
        if capacity == 0 {
            return Ok(outputs);
        }
        let bytes = capacity
            .checked_mul(usize::try_from(challenge.kib)? << 10)
            .context("Metal scratch size overflow")?;
        self.reserve_scratch(bytes, budget)?;
        for chunk in inputs.chunks(capacity).take_while(|_| !cancelled()) {
            let target = (&mut outputs, wait.as_deref_mut());
            autoreleasepool(|_| self.dispatch(challenge, chunk, target))?;
        }
        Ok(outputs)
    }

    fn reserve_scratch(&mut self, bytes: usize, budget: usize) -> Result<()> {
        if self
            .scratch
            .as_ref()
            .is_none_or(|buf| buf.length() < bytes || buf.length() > budget)
        {
            // Drop the old allocation first: both together may exceed the budget.
            self.scratch = None;
            self.scratch = Some(
                self.device
                    .newBufferWithLength_options(bytes, MTLResourceOptions::StorageModePrivate)
                    .with_context(|| {
                        format!("Metal failed to allocate {bytes} bytes of scratch space")
                    })?,
            );
        }
        Ok(())
    }

    fn dispatch(
        &mut self,
        challenge: &Challenge,
        inputs: &[[u8; 15]],
        target: Readback<'_>,
    ) -> Result<()> {
        let dispatch = Dispatch {
            command: self
                .queue
                .commandBuffer()
                .context("No Metal command buffer")?,
            challenge,
            scratch: self
                .scratch
                .as_ref()
                .context("Missing Metal scratch buffer")?,
            staging: &mut self.staging,
        };
        dispatch.run(&self.kernels, inputs, target)
    }
}

impl Dispatch<'_> {
    fn run(
        self,
        kernels: &Kernels,
        inputs: &[[u8; 15]],
        (outputs, wait): Readback<'_>,
    ) -> Result<()> {
        let count = inputs.len();
        let mapping = self.staging.contents();
        // SAFETY: the shared allocation holds MAX_BATCH * 32 bytes. The input
        // slice has at most MAX_BATCH tightly packed 15-byte arrays, alignment 1.
        // It does not alias this private mapping, and no command is in flight.
        unsafe {
            inputs
                .as_ptr()
                .copy_to_nonoverlapping(mapping.cast::<[u8; 15]>().as_ptr(), count);
        }
        self.encode(kernels, count)?;
        self.submit(wait)?;
        // SAFETY: successful completion synchronizes shared storage. last_hash
        // initialized exactly count * 32 bytes; byte arrays require alignment 1.
        // Copy the data out before any subsequent dispatch reuses the mapping.
        let hashes = unsafe { slice::from_raw_parts(mapping.cast::<[u8; 32]>().as_ptr(), count) };
        outputs.extend_from_slice(hashes);
        Ok(())
    }

    fn begin(&self, pipeline: &Pipeline, staging: Option<&Buffer>) -> Result<Encoder> {
        let encoder = self
            .command
            .computeCommandEncoder()
            .context("No Metal compute encoder")?;
        encoder.setComputePipelineState(pipeline);
        // SAFETY: slot 0 is a zero-offset ulong array in all three kernels.
        // Each group stays inside its own kib * 128 words. Scratch is retained
        // through completion and the separate encoders track buffer hazards.
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(self.scratch), 0, 0);
        }
        let kib = &self.challenge.kib;
        // SAFETY: slot 1 copies a single live, initialized uint in every kernel.
        unsafe {
            encoder.setBytes_length_atIndex(NonNull::from(kib).cast(), size_of_val(kib), 1);
        }
        if let Some(buffer) = staging {
            // SAFETY: slot 2 reads 15 bytes per input in first, then writes
            // four ulongs per input in last_hash. Offset zero is aligned and
            // the retained shared buffer is not CPU-accessed until completion.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(buffer), 0, 2);
            }
        }
        Ok(encoder)
    }

    fn encode(&self, kernels: &Kernels, count: usize) -> Result<()> {
        let first = self.begin(&kernels.first, Some(self.staging))?;
        let epoch = &self.challenge.epoch;
        // SAFETY: first's slot 3 copies the entire initialized 16-byte epoch.
        unsafe {
            first.setBytes_length_atIndex(NonNull::from(epoch).cast(), size_of_val(epoch), 3);
        }
        first.dispatchThreads_threadsPerThreadgroup(grid(count << 1), grid(LANES));
        first.endEncoding();

        let populate = self.begin(&kernels.populate, None)?;
        populate.dispatchThreadgroups_threadsPerThreadgroup(grid(count), grid(LANES));
        populate.endEncoding();

        let last = self.begin(&kernels.last, Some(self.staging))?;
        last.dispatchThreads_threadsPerThreadgroup(grid(count), grid(LANES));
        last.endEncoding();
        Ok(())
    }

    fn submit(&self, wait: Option<&mut Duration>) -> Result<()> {
        self.command.commit();
        gpu::timed_wait(wait, || self.command.waitUntilCompleted());
        ensure!(
            self.command.status() == MTLCommandBufferStatus::Completed,
            "Metal execution failed: {}",
            self.command.error().map_or_else(
                || "unknown driver error".to_owned(),
                |err| err.localizedDescription().to_string()
            )
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Gpu, batch_capacity, validate_threadgroup};
    use crate::cpu;
    use model::Challenge;

    const CHALLENGE: Challenge = Challenge {
        epoch: [0; 16],
        kib: 1 << 16,
        bits: 1,
    };

    #[test]
    fn rejects_incompatible_simd_groups() {
        assert!(
            validate_threadgroup(16, 512).is_err(),
            "shuffles need 32 lanes"
        );
        assert!(
            validate_threadgroup(64, 512).is_err(),
            "a partial SIMD group cannot populate a block"
        );
        assert!(
            validate_threadgroup(32, 16).is_err(),
            "pipeline cannot launch 32 threads"
        );
    }

    #[test]
    fn splits_oversized_work_without_reducing_the_cost() {
        assert!(
            matches!(batch_capacity(&CHALLENGE, 1024, 128 << 20), Ok(2)),
            "two full 64 MiB jobs fit"
        );
        assert!(
            batch_capacity(&CHALLENGE, 1, 63 << 20).is_err(),
            "one job exceeds the device budget"
        );
        assert!(
            batch_capacity(&CHALLENGE, 1025, 128 << 20).is_err(),
            "input overflows the staging buffer"
        );
    }

    #[test]
    fn rejects_unsupported_costs_instead_of_substituting_parameters() {
        for kib in [0, 32, 96, 1 << 17, u32::MAX] {
            let challenge = Challenge { kib, ..CHALLENGE };
            assert!(
                batch_capacity(&challenge, 1, 1 << 30).is_err(),
                "accepted {kib} KiB"
            );
        }
        for bits in [0, 35] {
            let challenge = Challenge { bits, ..CHALLENGE };
            assert!(
                batch_capacity(&challenge, 1, 1 << 30).is_err(),
                "accepted {bits} bits"
            );
        }
    }

    fn compare_digests(gpu: &mut Gpu, kib: u32, count: u8) {
        let inputs: Vec<_> = (0..count)
            .map(|seed| b"\0B3dE6gH9jK0mN\xff".map(|byte| byte.wrapping_add(seed)))
            .collect();
        for epoch in [*b"0123456789abcdef", *b"different epoch!"] {
            let challenge = Challenge {
                epoch,
                kib,
                bits: 17,
            };
            let expected = cpu::hash_batch(&challenge, &inputs).expect("CPU reference");
            let actual = gpu.hash_batch(&challenge, &inputs).expect("Metal batch");
            assert_eq!(actual, expected, "{} at {kib} KiB", gpu.name());
        }
    }

    #[test]
    fn stops_before_a_second_metal_command() {
        let mut gpu = Gpu::new().expect("Metal device");
        let challenge = Challenge {
            kib: 64,
            ..CHALLENGE
        };
        gpu.scratch_limit = 128 << 10;
        let mut stop = [false, true].into_iter();
        let actual = gpu
            .hash_until(
                (&challenge, &[[5; 15]; 5]),
                || stop.next().unwrap_or(true),
                None,
            )
            .expect("first command");
        let expected = cpu::hash_batch(&challenge, &[[5; 15]; 2]).expect("CPU reference");
        assert_eq!(actual, expected, "only the completed Metal command counts");
    }

    #[test]
    fn full_digests_match_rustcrypto_across_slices_salts_and_partial_batches() {
        let mut gpu = Gpu::new().expect("Metal device");
        // Force both an incomplete SIMD group and a split batch with a short tail.
        gpu.scratch_limit = gpu.scratch_limit.min(2 << 20);
        for (kib, count) in [
            (64, 35),
            (128, 1),
            (256, 3),
            (512, 5),
            (1024, 3),
            (2048, 1),
            (64, 0),
        ] {
            compare_digests(&mut gpu, kib, count);
        }
    }
}
