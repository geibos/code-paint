//! Headless Mesa compute. Only the calling thread owns the unshared GL context.

use std::{
    ptr,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Context as _, Result, ensure};
use glow::{HasContext as _, SHADER_STORAGE_BUFFER};
use khronos_egl as egl;
use model::Challenge;

use crate::{
    cpu, gpu,
    limits::{MAX_BATCH, memory_kib},
};

const SURFACELESS_MESA: u32 = 0x31dd;
const SUBGROUP_SIZE_KHR: u32 = 0x9532;
const SUBGROUP_SUPPORTED_STAGES_KHR: u32 = 0x9533;
const SUBGROUP_SUPPORTED_FEATURES_KHR: u32 = 0x9534;
const SUBGROUP_FEATURE_SHUFFLE_BIT_KHR: i32 = 0x10;
const VBO_FREE_MEMORY_ATI: u32 = 0x87fb;
const CONFIG: &[i32] = &[
    egl::SURFACE_TYPE,
    egl::PBUFFER_BIT,
    egl::RENDERABLE_TYPE,
    egl::OPENGL_BIT,
    egl::NONE,
];
const CORE: &[i32] = &[
    egl::CONTEXT_MAJOR_VERSION,
    4,
    egl::CONTEXT_MINOR_VERSION,
    6,
    egl::CONTEXT_OPENGL_PROFILE_MASK,
    egl::CONTEXT_OPENGL_CORE_PROFILE_BIT,
    egl::NONE,
];
const SOFTWARE: &[&str] = &[
    "llvmpipe",
    "softpipe",
    "swrast",
    "software",
    "swiftshader",
    "lavapipe",
];
type Digests = Vec<[u8; 32]>;
const INIT: &str = concat!(
    include_str!("../shaders/blake2b.comp"),
    include_str!("../shaders/init.comp")
);
const FILL: &str = include_str!("../shaders/fill.comp");
const FINISH: &str = concat!(
    include_str!("../shaders/blake2b.comp"),
    include_str!("../shaders/finish.comp")
);

// Mesa returns the same default surfaceless display to all threads. EGL
// initialization isn't reference counted: terminating it invalidates peers.
#[expect(
    clippy::mutex_atomic,
    reason = "EGL initialize and terminate must be serialized with the counter transitions"
)]
static DISPLAY_USERS: Mutex<usize> = Mutex::new(0);

struct Headless {
    api: egl::DynamicInstance<egl::EGL1_5>,
    display: egl::Display,
    context: Option<egl::Context>,
}

impl Headless {
    fn open_display() -> Result<Self> {
        // SAFETY: the trusted system libEGL.so.1 supplies the EGL 1.5 ABI.
        // khronos-egl keeps the library loaded while its entry points are used.
        let api = unsafe { egl::DynamicInstance::<egl::EGL1_5>::load_required() }
            .context("loading EGL 1.5")?;
        let extensions = api.query_string(None, egl::EXTENSIONS)?.to_str()?;
        ensure!(
            extensions
                .split_ascii_whitespace()
                .any(|ext| ext == "EGL_MESA_platform_surfaceless"),
            "EGL_MESA_platform_surfaceless unavailable"
        );
        // SAFETY: MESA_platform_surfaceless requires EGL_DEFAULT_DISPLAY;
        // no native window or pointer is borrowed and the list is terminated.
        let display = unsafe {
            api.get_platform_display(SURFACELESS_MESA, egl::DEFAULT_DISPLAY, &[egl::ATTRIB_NONE])
        }
        .context("opening surfaceless Mesa display")?;
        Self::acquire(api, display)
    }

    fn acquire(api: egl::DynamicInstance<egl::EGL1_5>, display: egl::Display) -> Result<Self> {
        let mut users = DISPLAY_USERS.lock().unwrap_or_else(PoisonError::into_inner);
        if *users == 0 {
            let _version = api
                .initialize(display)
                .context("initializing Mesa display")?;
        }
        *users = users.checked_add(1).context("too many EGL contexts")?;
        drop(users);
        Ok(Self {
            api,
            display,
            context: None,
        })
    }

    fn new() -> Result<Self> {
        let mut session = Self::open_display()?;
        session
            .api
            .bind_api(egl::OPENGL_API)
            .context("binding desktop OpenGL")?;
        let config = session
            .api
            .choose_first_config(session.display, CONFIG)?
            .context("no headless OpenGL configuration")?;
        let context = session
            .api
            .create_context(session.display, config, None, CORE)
            .context("creating OpenGL 4.6 core context")?;
        session.context = Some(context);
        session.activate()?;
        Ok(session)
    }

    fn activate(&self) -> Result<()> {
        if self.api.get_current_context() != self.context {
            self.api
                .make_current(self.display, None, None, self.context)
                .context("activating surfaceless OpenGL context")?;
        }
        Ok(())
    }

    #[expect(
        clippy::as_conversions,
        reason = "eglGetProcAddress returns a function pointer; glow requires an opaque pointer on Linux"
    )]
    fn load_gl(&self) -> glow::Context {
        // SAFETY: EGL has made this desktop GL context current. All entry
        // points come from its driver, which outlives the glow function table.
        unsafe {
            glow::Context::from_loader_function(|name| {
                self.api
                    .get_proc_address(name)
                    .map_or(ptr::null(), |func| (func as *const ()).cast())
            })
        }
    }
}

impl Drop for Headless {
    fn drop(&mut self) {
        if let Some(context) = self.context {
            if self.api.get_current_context() == Some(context) {
                let _ = self.api.make_current(self.display, None, None, None);
            }
            // This context has no share group. Destruction releases every
            // program and buffer, including a partially constructed pipeline.
            let _ = self.api.destroy_context(self.display, context);
        }
        let mut users = DISPLAY_USERS.lock().unwrap_or_else(PoisonError::into_inner);
        *users = users.saturating_sub(1);
        if *users == 0 {
            let _ = self.api.terminate(self.display);
        }
    }
}

fn check_device(renderer: &str, width: i32, stages: i32, features: i32) -> Result<()> {
    let lower = renderer.to_ascii_lowercase();
    ensure!(
        !SOFTWARE.iter().any(|marker| lower.contains(marker)),
        "software OpenGL renderer: {renderer}"
    );
    ensure!(
        width >= 32
            && stages & i32::try_from(glow::COMPUTE_SHADER_BIT)? != 0
            && features & SUBGROUP_FEATURE_SHUFFLE_BIT_KHR != 0,
        "{renderer} lacks compute subgroup shuffle with at least 32 lanes"
    );
    Ok(())
}

fn check_gl(graphics: &glow::Context, operation: &str) -> Result<()> {
    // SAFETY: the caller holds the current EGL context on this thread.
    let error = unsafe { graphics.get_error() };
    ensure!(
        error == glow::NO_ERROR,
        "{operation}: OpenGL error 0x{error:04x}"
    );
    Ok(())
}

struct Device {
    name: String,
    budget: usize,
}

fn device(graphics: &glow::Context) -> Result<Device> {
    // SAFETY: GL_RENDERER and GL_VERSION are strings in the current context.
    let renderer = unsafe { graphics.get_parameter_string(glow::RENDERER) };
    let extensions = graphics.supported_extensions();
    for required in ["GL_ARB_gpu_shader_int64", "GL_KHR_shader_subgroup"] {
        ensure!(extensions.contains(required), "{renderer} lacks {required}");
    }
    // SAFETY: the three scalar queries are defined by GL_KHR_shader_subgroup.
    let width = unsafe { graphics.get_parameter_i32(SUBGROUP_SIZE_KHR) };
    // SAFETY: stages is a single GLint in the extension checked above.
    let stages = unsafe { graphics.get_parameter_i32(SUBGROUP_SUPPORTED_STAGES_KHR) };
    // SAFETY: features is a single GLint in the extension checked above.
    let features = unsafe { graphics.get_parameter_i32(SUBGROUP_SUPPORTED_FEATURES_KHR) };
    check_device(&renderer, width, stages, features)?;
    let budget = scratch_budget(graphics)?;
    // SAFETY: GL_VERSION is a driver-owned string in the current context.
    let version = unsafe { graphics.get_parameter_string(glow::VERSION) };
    check_gl(graphics, "querying device limits")?;
    Ok(Device {
        name: format!("{renderer} / OpenGL {version}"),
        budget,
    })
}

fn scratch_budget(graphics: &glow::Context) -> Result<usize> {
    // SAFETY: this core limit is a single GLint64, not a vector.
    let block_size = unsafe { graphics.get_parameter_i64(glow::MAX_SHADER_STORAGE_BLOCK_SIZE) };
    let mut budget = (usize::try_from(memory_kib())? << 10).min(usize::try_from(block_size)?);
    if graphics.supported_extensions().contains("GL_ATI_meminfo") {
        let mut pools = [0; 4];
        // SAFETY: ATI_meminfo writes four GLint values, in KiB.
        unsafe {
            graphics.get_parameter_i32_slice(VBO_FREE_MEMORY_ATI, &mut pools);
        }
        let [free, largest, _, _] = pools;
        // Mesa may not report the largest contiguous allocation. Leave half
        // the available pool for other workloads; GL allocation is definitive.
        let available = if largest > 0 { free.min(largest) } else { free };
        budget = budget.min(usize::try_from(available)? << 9);
    }
    ensure!(budget >= 64 << 10, "insufficient OpenGL buffer memory");
    Ok(budget)
}

fn compile(graphics: &glow::Context, stage: &str, source: &str) -> Result<glow::Program> {
    // SAFETY: GL 4.6 supports compute shaders. All objects in this function
    // belong to the same current, unshared context, including on failure.
    let shader =
        unsafe { graphics.create_shader(glow::COMPUTE_SHADER) }.map_err(anyhow::Error::msg)?;
    // SAFETY: the live shader copies the embedded source during this call.
    unsafe {
        graphics.shader_source(shader, source);
    }
    // SAFETY: shader is live and has source in this context.
    unsafe {
        graphics.compile_shader(shader);
    }
    // SAFETY: shader was just compiled and is still live.
    let compiled = unsafe { graphics.get_shader_compile_status(shader) };
    if !compiled {
        // SAFETY: compilation failure leaves the shader log readable.
        let log = unsafe { graphics.get_shader_info_log(shader) };
        anyhow::bail!("OpenGL {stage} compilation failed: {log}");
    }
    link(graphics, stage, shader)
}

fn link(graphics: &glow::Context, stage: &str, shader: glow::Shader) -> Result<glow::Program> {
    // SAFETY: this context is still current.
    let program = unsafe { graphics.create_program() }.map_err(anyhow::Error::msg)?;
    // SAFETY: program and shader are live and belong to this context.
    unsafe {
        graphics.attach_shader(program, shader);
    }
    // SAFETY: program has a compiled compute shader attached.
    unsafe {
        graphics.link_program(program);
    }
    // SAFETY: linked programs retain their executable after shader deletion.
    unsafe {
        graphics.delete_shader(shader);
    }
    // SAFETY: the program is live and was just linked.
    let linked = unsafe { graphics.get_program_link_status(program) };
    if !linked {
        // SAFETY: link failure leaves the program log readable.
        let log = unsafe { graphics.get_program_info_log(program) };
        anyhow::bail!("OpenGL {stage} link failed: {log}");
    }
    Ok(program)
}

fn batch_size(challenge: &Challenge, count: usize, budget: usize) -> Result<usize> {
    cpu::validate(challenge)?;
    ensure!(
        count <= MAX_BATCH,
        "OpenGL batch exceeds {MAX_BATCH} inputs"
    );
    let bytes = usize::try_from(challenge.kib)? << 10;
    let capacity = budget
        .checked_div(bytes)
        .context("invalid Argon2 memory cost")?;
    ensure!(
        capacity > 0,
        "OpenGL cannot allocate {} KiB per hash",
        challenge.kib
    );
    Ok(capacity.min(count))
}

/// A thread-bound, dynamically loaded OpenGL compute pipeline.
pub(super) struct Gpu {
    graphics: glow::Context,
    session: Headless,
    programs: [glow::Program; 3],
    scratch: glow::Buffer,
    transfer: glow::Buffer,
    allocated: usize,
    device: Device,
}

impl Gpu {
    /// Open a hardware compute context without a window system.
    pub(super) fn new() -> Result<Self> {
        let session = Headless::new()?;
        let graphics = session.load_gl();
        let device = device(&graphics)?;
        let programs = [
            compile(&graphics, "init", INIT)?,
            compile(&graphics, "fill", FILL)?,
            compile(&graphics, "finish", FINISH)?,
        ];
        // SAFETY: both buffers are owned by the active context.
        let scratch = unsafe { graphics.create_buffer() }.map_err(anyhow::Error::msg)?;
        let transfer = Self::transfer_buffer(&graphics)?;
        Ok(Self {
            graphics,
            session,
            programs,
            scratch,
            transfer,
            allocated: 0,
            device,
        })
    }

    fn transfer_buffer(graphics: &glow::Context) -> Result<glow::Buffer> {
        // SAFETY: this context remains current for transfer allocation.
        let transfer = unsafe { graphics.create_buffer() }.map_err(anyhow::Error::msg)?;
        // SAFETY: transfer is a newly created buffer in the current context.
        unsafe {
            graphics.bind_buffer(SHADER_STORAGE_BUFFER, Some(transfer));
        }
        let bytes = i32::try_from(MAX_BATCH << 5)?;
        // SAFETY: the bound buffer receives storage for 1024 complete digests.
        unsafe {
            graphics.buffer_data_size(SHADER_STORAGE_BUFFER, bytes, glow::DYNAMIC_COPY);
        }
        // SAFETY: binding 1 is valid in GL 4.6 and matches both hash stages.
        unsafe {
            graphics.bind_buffer_base(SHADER_STORAGE_BUFFER, 1, Some(transfer));
        }
        check_gl(graphics, "allocating OpenGL transfer buffer")?;
        Ok(transfer)
    }

    /// Return the driver and hardware identity for calibration.
    pub(super) fn name(&self) -> String {
        self.device.name.clone()
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.allocated {
            let size = i32::try_from(bytes)?;
            // SAFETY: scratch belongs to this currently active context.
            unsafe {
                self.graphics
                    .bind_buffer(SHADER_STORAGE_BUFFER, Some(self.scratch));
            }
            // SAFETY: the active buffer is unmapped; size is within the SSBO
            // limit. No dispatch relies on it until allocation is checked.
            unsafe {
                self.graphics
                    .buffer_data_size(SHADER_STORAGE_BUFFER, size, glow::DYNAMIC_COPY);
            }
            // SAFETY: binding zero is the scratch block of every stage.
            unsafe {
                self.graphics
                    .bind_buffer_base(SHADER_STORAGE_BUFFER, 0, Some(self.scratch));
            }
            check_gl(&self.graphics, "allocating OpenGL scratch memory")?;
            self.allocated = bytes;
        }
        Ok(())
    }

    /// Compute one Argon2id v1.3 digest per message in input order.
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
        let chunk = batch_size(challenge, inputs.len(), self.device.budget)?;
        if chunk == 0 {
            return Ok(Vec::new());
        }
        self.prepare_batch(challenge, chunk)?;
        let mut output = vec![[0; 32]; inputs.len()];
        let mut completed = 0_usize;
        for (messages, digests) in inputs.chunks(chunk).zip(output.chunks_mut(chunk)) {
            if cancelled() {
                break;
            }
            self.dispatch((challenge, messages), digests, wait.as_deref_mut())?;
            completed = completed.saturating_add(digests.len());
        }
        output.truncate(completed);
        Ok(output)
    }

    fn prepare_batch(&mut self, challenge: &Challenge, chunk: usize) -> Result<()> {
        self.session.activate()?;
        let bytes = chunk
            .checked_mul(usize::try_from(challenge.kib)? << 10)
            .context("OpenGL buffer size overflow")?;
        self.reserve(bytes)?;
        // SAFETY: transfer belongs to the active context. Dispatch does not
        // change this generic binding, so readback uses the same buffer.
        unsafe {
            self.graphics
                .bind_buffer(SHADER_STORAGE_BUFFER, Some(self.transfer));
        }
        Ok(())
    }

    fn dispatch(
        &self,
        (challenge, messages): gpu::Inputs<'_>,
        digests: &mut [[u8; 32]],
        wait: Option<&mut Duration>,
    ) -> Result<()> {
        let graphics = &self.graphics;
        let count = u32::try_from(messages.len())?;
        // SAFETY: the bound transfer buffer has room for the epoch followed
        // by 1024 packed inputs. GL copies each borrowed slice before return.
        unsafe {
            graphics.buffer_sub_data_u8_slice(SHADER_STORAGE_BUFFER, 0, &challenge.epoch);
        }
        // SAFETY: at most 15 * 1024 bytes follow the 16-byte epoch.
        unsafe {
            graphics.buffer_sub_data_u8_slice(SHADER_STORAGE_BUFFER, 16, messages.as_flattened());
        }
        check_gl(graphics, "uploading OpenGL inputs")?;
        self.run_stages(challenge.kib, count);
        gpu::timed_wait(wait, || {
            // SAFETY: GetBufferSubData is synchronous; digests exclusively borrows
            // the output and has the same count as the dispatched messages.
            unsafe {
                graphics.get_buffer_sub_data(SHADER_STORAGE_BUFFER, 0, digests.as_flattened_mut());
            }
        });
        check_gl(graphics, "executing OpenGL Argon2id")
    }

    fn run_stages(&self, kib: u32, count: u32) {
        let graphics = &self.graphics;
        let groups = [count.div_ceil(16), count, count.div_ceil(32)];
        for (program, groups_x) in self.programs.iter().zip(groups) {
            // SAFETY: all three programs were linked in this current context.
            unsafe {
                graphics.use_program(Some(*program));
            }
            // SAFETY: every embedded kernel declares uvec2 batch at location 0.
            unsafe {
                graphics.uniform_2_u32(Some(&glow::NativeUniformLocation(0)), kib, count);
            }
            // SAFETY: at most 1024 workgroups; the two rounded stages guard
            // their tails. Each fill group owns exactly one hash's scratch.
            unsafe {
                graphics.dispatch_compute(groups_x, 1, 1);
            }
            // SAFETY: both bits are defined for compute in GL 4.6; publish
            // SSBO writes to subsequent kernels and the blocking readback.
            unsafe {
                graphics.memory_barrier(
                    glow::SHADER_STORAGE_BARRIER_BIT | glow::BUFFER_UPDATE_BARRIER_BIT,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Gpu, batch_size, check_device};
    use crate::cpu;
    use model::Challenge;
    use std::array;

    #[test]
    fn refuses_software_or_incompatible_subgroups() {
        for (renderer, width, stages, features) in [
            ("llvmpipe (LLVM 18)", 32, 32, 16),
            ("AMD Radeon", 16, 32, 16),
            ("AMD Radeon", 64, 1, 16),
            ("AMD Radeon", 64, 32, 1),
        ] {
            assert!(
                check_device(renderer, width, stages, features).is_err(),
                "incompatible device accepted: {renderer}, width {width}, stages {stages}, features {features}"
            );
        }
    }

    #[test]
    fn splits_batches_but_never_reduces_memory_cost() {
        let challenge = Challenge {
            epoch: [0; 16],
            bits: 34,
            kib: 1 << 16,
        };
        assert!(
            matches!(batch_size(&challenge, 5, 128 << 20), Ok(2)),
            "two hashes fit"
        );
        assert!(
            batch_size(&challenge, 1, (64 << 20) - 1).is_err(),
            "one hash exceeds budget"
        );
    }

    #[test]
    fn rejects_malformed_challenges_and_oversized_batches() {
        for (kib, bits, count) in [
            (0, 1, 1),
            (32, 1, 1),
            (65, 1, 1),
            (1 << 17, 1, 1),
            (64, 0, 1),
            (64, 35, 1),
            (64, 1, 1025),
        ] {
            let challenge = Challenge {
                epoch: [0; 16],
                bits,
                kib,
            };
            assert!(
                batch_size(&challenge, count, 256 << 20).is_err(),
                "accepted {kib} KiB, {bits} bits, {count} inputs"
            );
        }
    }

    fn messages() -> [[u8; 15]; 33] {
        array::from_fn(|index| {
            let mut byte = u8::try_from(index).unwrap_or_default();
            array::from_fn(|_| {
                byte = byte.wrapping_add(53);
                byte
            })
        })
    }

    fn cases() -> impl Iterator<Item = (Challenge, usize)> {
        let epoch = *b"0123456789abcdef";
        [
            (64, epoch, 33),
            (64, [0xff; 16], 33),
            (256, epoch, 17),
            (1024, epoch, 3),
            (2048, epoch, 1),
        ]
        .into_iter()
        .map(|(kib, salt, count)| {
            (
                Challenge {
                    epoch: salt,
                    kib,
                    bits: 8,
                },
                count,
            )
        })
    }

    #[test]
    #[ignore = "requires hardware OpenGL with EGL_MESA_platform_surfaceless"]
    fn stops_before_a_second_opengl_dispatch() {
        let mut gpu = Gpu::new().expect("OpenGL device");
        let challenge = Challenge {
            epoch: [8; 16],
            bits: 8,
            kib: 64,
        };
        gpu.device.budget = 128 << 10;
        let mut stop = [false, true].into_iter();
        let actual = gpu
            .hash_until(
                (&challenge, &[[5; 15]; 5]),
                || stop.next().unwrap_or(true),
                None,
            )
            .expect("first dispatch");
        let expected = cpu::hash_batch(&challenge, &[[5; 15]; 2]).expect("CPU reference");
        assert_eq!(actual, expected, "only the completed GL dispatch counts");
    }

    #[test]
    #[ignore = "requires hardware OpenGL with EGL_MESA_platform_surfaceless"]
    fn headless_matches_rustcrypto() {
        let mut gpu = Gpu::new().expect("required hardware OpenGL backend");
        // Force multiple dispatches and a one-element tail even on large GPUs.
        gpu.device.budget = gpu.device.budget.min(2 << 20);
        let inputs = messages();
        for (challenge, count) in cases() {
            let (batch, _) = inputs.split_at(count);
            let actual = gpu.hash_batch(&challenge, batch).expect("OpenGL digest");
            let expected = cpu::hash_batch(&challenge, batch).expect("RustCrypto digest");
            assert_eq!(actual, expected, "{} at {} KiB", gpu.name(), challenge.kib);
        }
    }
}
