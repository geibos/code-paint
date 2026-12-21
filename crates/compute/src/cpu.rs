use crate::limits::{MAX_BATCH, memory_kib};
use anyhow::{Context as _, Result, anyhow, ensure};
use argon2::{Algorithm, Argon2, Block, Params, Version};
use model::{Challenge, Pixel, Work};
use std::sync::Mutex;

pub(super) type Digests = Vec<[u8; 32]>;

pub(super) fn validate(challenge: &Challenge) -> Result<()> {
    let Challenge { kib, bits, .. } = *challenge;
    ensure!(
        (64..=0x0001_0000).contains(&kib) && kib.is_power_of_two(),
        "Unsupported Canvas memory cost: {kib} KiB"
    );
    ensure!(
        (1..=34).contains(&bits),
        "Unsupported Canvas difficulty: {bits} bits"
    );
    Ok(())
}

pub(super) fn validate_work(work: &Work) -> Result<()> {
    validate(&work.challenge)?;
    ensure!(
        (1..=4_096).contains(&work.attempts),
        "Invalid attempt count: {}",
        work.attempts
    );
    let last_offset = u64::from(work.attempts.saturating_sub(1));
    ensure!(
        work.start.checked_add(last_offset).is_some(),
        "Nonce range overflows u64"
    );
    Ok(())
}

// Canvas hashes public x/y coordinates and nonce in little endian, not a textual hex nonce.
#[expect(
    clippy::little_endian_bytes,
    reason = "Canvas message format fixes the byte order"
)]
pub(super) const fn message(pixel: Pixel, nonce: u64) -> [u8; 15] {
    let [col_lo, col_hi] = pixel.x.to_le_bytes();
    let [row_lo, row_hi] = pixel.y.to_le_bytes();
    let [red, green, blue] = pixel.rgb;
    let [byte0, byte1, byte2, byte3, byte4, byte5, byte6, byte7] = nonce.to_le_bytes();
    [
        col_lo, col_hi, row_lo, row_hi, red, green, blue, byte0, byte1, byte2, byte3, byte4, byte5,
        byte6, byte7,
    ]
}

pub(super) fn matches(digest: &[u8; 32], bits: u8) -> bool {
    // Canvas difficulty reaches 34 bits. Compare the high bits of the first 64, not 32.
    digest
        .first_chunk::<8>()
        .is_some_and(|prefix| u64::from_be_bytes(*prefix).leading_zeros() >= u32::from(bits))
}

/// Check a public Canvas proof against this exact assignment, including its nonce range.
/// Invalid, oversized or unaffordable assignments fail closed.
#[must_use]
pub fn verify(work: &Work, nonce: u64) -> bool {
    if validate_work(work).is_err()
        || nonce
            .checked_sub(work.start)
            .is_none_or(|offset| offset >= u64::from(work.attempts))
        || work.challenge.kib > memory_kib()
    {
        return false;
    }
    Cpu::default()
        .hash(&work.challenge, &message(work.pixel, nonce))
        .is_ok_and(|digest| matches(&digest, work.challenge.bits))
}

// CPU search lane zero lends its workspace to the GPU verifier between hashes.
// All other search lanes are private. With GPU-only profiles there is no CPU
// searcher, just the one mandatory verifier.
#[derive(Default)]
pub(super) struct Team(Mutex<Cpu>);

impl Team {
    pub(super) fn lane(&self, index: usize) -> Lane<'_> {
        Lane {
            shared: (index == 0).then_some(&self.0),
            private: Cpu::default(),
        }
    }
}

pub(super) struct Lane<'team> {
    shared: Option<&'team Mutex<Cpu>>,
    private: Cpu,
}

impl Lane<'_> {
    pub(super) fn hash(&mut self, challenge: &Challenge, input: &[u8; 15]) -> Result<[u8; 32]> {
        if let Some(shared) = self.shared {
            let mut cpu = shared
                .lock()
                .map_err(|_poison| anyhow!("CPU verifier failed"))?;
            cpu.hash(challenge, input)
        } else {
            self.private.hash(challenge, input)
        }
    }
}

// Each worker reuses its own Argon2 blocks and context, including across salt changes.
#[derive(Default)]
pub(super) struct Cpu {
    engine: Argon2<'static>,
    blocks: Vec<Block>,
}

impl Cpu {
    pub(super) fn hash(&mut self, challenge: &Challenge, input: &[u8; 15]) -> Result<[u8; 32]> {
        if self.engine.params().m_cost() != challenge.kib || self.blocks.is_empty() {
            self.configure(challenge)?;
        }
        let mut digest = [0; 32];
        self.engine
            .hash_password_into_with_memory(input, &challenge.epoch, &mut digest, &mut self.blocks)
            .map_err(|err| anyhow!("Canvas Argon2id: {err}"))?;
        Ok(digest)
    }

    fn configure(&mut self, challenge: &Challenge) -> Result<()> {
        validate(challenge)?;
        let cost = Params::new(challenge.kib, 1, 1, Some(32))
            .map_err(|err| anyhow!("Argon2 cost: {err}"))?;
        let count = cost.block_count();
        if self.blocks.len() < count {
            // No prefix needs preserving. Release a smaller allocation before growing it.
            self.blocks = Vec::new();
            self.blocks
                .try_reserve_exact(count)
                .with_context(|| format!("Cannot reserve {count} KiB for Argon2"))?;
            self.blocks.resize(count, Block::new());
        }
        self.engine = Argon2::new(Algorithm::Argon2id, Version::V0x13, cost);
        Ok(())
    }
}

pub(super) fn hash_batch(challenge: &Challenge, inputs: &[[u8; 15]]) -> Result<Digests> {
    validate(challenge)?;
    ensure!(inputs.len() <= MAX_BATCH, "Oversized CPU batch");
    ensure!(
        challenge.kib <= memory_kib(),
        "Insufficient memory for {} KiB",
        challenge.kib
    );
    let mut cpu = Cpu::default();
    inputs
        .iter()
        .map(|input| cpu.hash(challenge, input))
        .collect()
}

pub(super) fn self_check() -> Result<()> {
    // Independent Node.js crypto.argon2Sync vector, m=128 KiB, t=p=1, version 19.
    let challenge = Challenge {
        epoch: [
            16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
        ],
        bits: 2,
        kib: 128,
    };
    let pixel = Pixel {
        x: 0x0123,
        y: 0x0456,
        rgb: [0x31, 0x7f, 0xad],
    };
    let expected = [
        0x2a, 0xe9, 0xb8, 0xe4, 0xb6, 0xf5, 0x8c, 0xa8, 0xcb, 0x66, 0x6d, 0x15, 0x64, 0xcd, 0x12,
        0x9f, 0xa0, 0x7c, 0x95, 0x8d, 0x95, 0x8f, 0xb6, 0x4e, 0xdd, 0x6c, 0xdf, 0x78, 0x55, 0xe2,
        0x80, 0x6a,
    ];
    let actual = hash_batch(&challenge, &[message(pixel, 0xfe01_0000_1122_3344)])?;
    ensure!(actual == [expected], "CPU Argon2id self-check failed");
    Ok(())
}
