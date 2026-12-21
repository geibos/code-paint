use anyhow::{Result, ensure};
use std::{
    cell::Cell,
    thread,
    time::{Duration, Instant},
};
use sysinfo::System;

pub(super) const MAX_BATCH: usize = 1_024;
pub(super) const MAX_THREADS: usize = 256;
const CPU_KIB: u32 = 256 << 10;
const GPU_KIB: u32 = 512 << 10;
type Snapshot = Option<(Instant, u32)>;

// A profile is also a LAN message. Driver strings can include ANSI controls or
// multi-line shader diagnostics. Keep room for two device labels in the fingerprint.
pub(super) fn metadata(mut text: String, byte_cap: usize) -> String {
    text.retain(|character| !character.is_control());
    if let Some((boundary, _)) = text
        .char_indices()
        .find(|(offset, character)| offset.saturating_add(character.len_utf8()) > byte_cap)
    {
        text.truncate(boundary);
    }
    text
}

pub(super) fn device_label(text: String) -> String {
    metadata(text, 448)
}

pub(super) fn parallelism() -> usize {
    thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_THREADS)
}

// At most a quarter of available RAM per backend. Also leave space for the single
// CPU verifier, the display, the OS and transient allocations on unified-memory GPUs.
pub(super) fn memory_kib() -> u32 {
    thread_local! {
        static LIMIT: Cell<Snapshot> = const { Cell::new(None) };
    }
    LIMIT.with(|cached| {
        if let Some((when, limit)) = cached.get()
            && when.elapsed() < Duration::from_millis(250)
        {
            return limit;
        }
        let mut system = System::new();
        system.refresh_memory();
        let bytes = available(&system);
        let limit = u32::try_from(bytes >> 12).unwrap_or(u32::MAX).min(GPU_KIB);
        cached.set(Some((Instant::now(), limit)));
        limit
    })
}

fn available(system: &System) -> u64 {
    let mut bytes = system.available_memory().max(system.free_memory());
    // sysinfo 0.37 on macOS subtracts the compressor from inactive pages in
    // `available_memory`, sometimes returning zero. `used_memory` already includes it.
    if cfg!(target_os = "macos") && system.used_memory() > 0 {
        bytes = bytes.max(system.total_memory().saturating_sub(system.used_memory()));
    }
    system
        .cgroup_limits()
        .map_or(bytes, |group| bytes.min(group.free_memory))
}

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub threads: usize,
    pub gpu_kib: u32,
}

impl Limits {
    pub(super) fn new(threads: usize, max_cost: u32, budget: u32) -> Result<Self> {
        ensure!(threads <= MAX_THREADS, "CPU thread limit is {MAX_THREADS}");
        let lanes = budget
            .min(CPU_KIB)
            .checked_div(max_cost)
            .unwrap_or_default();
        ensure!(lanes > 0, "Insufficient RAM: need {max_cost} KiB per hash");
        Ok(Self {
            threads: threads.min(usize::try_from(lanes)?),
            gpu_kib: budget.min(GPU_KIB),
        })
    }

    pub(super) fn batch(self, kib: u32) -> usize {
        self.gpu_kib
            .checked_div(kib)
            .and_then(|capacity| usize::try_from(capacity).ok())
            .unwrap_or_default()
            .min(MAX_BATCH)
    }
}
