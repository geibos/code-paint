use crate::{Attempt, Config, Conflict, Reply};
use anyhow::{Context as _, Result, ensure};
use argon2::{Algorithm, Argon2, Params, Version};
use core::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use model::{Board, Challenge, Pixel};
use std::collections::HashSet;
use tokio::{
    sync::{Mutex, broadcast},
    task,
    time::Instant,
};

pub(super) const SIDE: u32 = 1024;
pub(super) const BITS: u8 = 3;
pub(super) const KIB: u32 = 64;
pub(super) const END: &str = "2099-01-01T00:00:00Z";
const EPOCH: Duration = Duration::from_secs(60);
const MAX_PROOFS: usize = 64 * 1024;

#[derive(Clone)]
pub(super) enum Event {
    Pixel(Pixel, String),
    Reload,
    Disconnect,
}

// Include all the challenge-bound data; changing author must not let a proof pay twice.
type Proof = (u128, usize, [u8; 3], u64);

struct State {
    board: Board,
    epoch: u128,
    previous: Option<u128>,
    started: Instant,
    slot: u64,
    spent: HashSet<Proof>,
}

impl State {
    fn rotate(&mut self) {
        let slot = self.started.elapsed().as_secs().div_euclid(EPOCH.as_secs());
        let steps = slot.saturating_sub(self.slot);
        if steps == 0 && self.spent.len() < MAX_PROOFS {
            return;
        }
        self.slot = slot;
        self.advance(steps);
    }

    fn advance(&mut self, steps: u64) {
        // Zero means a forced invalidation, not a scheduled rotation.
        self.previous = (steps == 1 && self.spent.len() < MAX_PROOFS).then_some(self.epoch);
        self.spent.retain(|proof| Some(proof.0) == self.previous);
        self.epoch = self.epoch.wrapping_add(u128::from(steps.max(1)));
    }

    fn price(&self, index: usize) -> Challenge {
        let heat = self
            .board
            .heat
            .as_ref()
            .and_then(|map| map.get(index))
            .copied()
            .unwrap_or_default();
        Challenge {
            bits: BITS.saturating_add(heat),
            kib: KIB,
            epoch: self.epoch.to_be_bytes(),
        }
    }

    fn check(&mut self, attempt: Attempt<'_>) -> Result<Proof, Reply> {
        self.rotate();
        let pixel = attempt.pixel;
        let Some(index) = self.board.index(pixel.x, pixel.y) else {
            return Err(Reply::Invalid("Pixel outside board".into()));
        };
        let epoch = u128::from_be_bytes(attempt.challenge.epoch);
        let proof = (epoch, index, pixel.rgb, attempt.nonce);
        if (epoch != self.epoch && Some(epoch) != self.previous)
            || self.spent.contains(&proof)
            || self.price(index).bits != attempt.challenge.bits
            || attempt.challenge.kib != KIB
        {
            return Err(Reply::Conflict(Conflict::default()));
        }
        Ok(proof)
    }

    fn set_pixel(&mut self, pixel: Pixel, index: usize) -> Result<()> {
        let target = self.board.rgb.get_mut(index).context("Missing pixel")?;
        let heat = self
            .board
            .heat
            .as_mut()
            .and_then(|map| map.get_mut(index))
            .context("Missing heat")?;
        *target = pixel.rgb;
        *heat = heat.saturating_add(1).min(4);
        Ok(())
    }
}

/// No URL, HTTP client or fallback route can be reached from this type.
pub(super) struct Simulation {
    state: Mutex<State>,
    events: broadcast::Sender<Event>,
    subscribed: AtomicBool,
}

impl Simulation {
    pub(super) fn new() -> Self {
        let board = Board {
            width: SIDE,
            height: SIDE,
            rgb: vec![[255; 3]; 1024 * 1024],
            heat: Some(vec![0; 1024 * 1024]),
        };
        Self {
            state: Mutex::new(State {
                board,
                epoch: 1,
                previous: None,
                started: Instant::now(),
                slot: 0,
                spent: HashSet::new(),
            }),
            events: broadcast::channel(1024).0,
            subscribed: AtomicBool::new(false),
        }
    }

    pub(super) async fn restore(&self, board: &Board) -> Result<()> {
        let mut state = self.state.lock().await;
        ensure!(
            !self.subscribed.load(Ordering::Acquire),
            "Dry subscription already started"
        );
        ensure!(
            board.width == SIDE && board.height == SIDE && board.rgb.len() == state.board.rgb.len(),
            "Invalid dry board dimensions or RGB length"
        );
        state.board.rgb.copy_from_slice(&board.rgb);
        drop(state);
        Ok(())
    }

    pub(super) async fn snapshot(&self) -> (Config, Board) {
        (
            Config {
                base_bits: BITS,
                pow_kib: KIB,
                ends_at: END.into(),
                read_only: false,
            },
            self.state.lock().await.board.clone(),
        )
    }

    pub(super) async fn rgb(&self) -> Vec<u8> {
        self.state.lock().await.board.rgb.as_flattened().to_vec()
    }

    pub(super) async fn heat(&self) -> Option<Vec<u8>> {
        self.state.lock().await.board.heat.clone()
    }

    pub(super) async fn challenge(&self, pixel: Pixel) -> Result<Challenge> {
        let mut state = self.state.lock().await;
        let index = state
            .board
            .index(pixel.x, pixel.y)
            .context("Pixel outside simulator board")?;
        state.rotate();
        Ok(state.price(index))
    }

    pub(super) fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.subscribed.store(true, Ordering::Release);
        self.events.subscribe()
    }

    pub(super) fn notify(&self, event: Event) {
        // No subscribers is a normal state during preview.
        let _ = self.events.send(event);
    }

    pub(super) async fn expire(&self) {
        self.state.lock().await.advance(0);
    }

    pub(super) async fn overwrite(&self, pixel: Pixel) -> Result<()> {
        let mut state = self.state.lock().await;
        let index = state
            .board
            .index(pixel.x, pixel.y)
            .context("Pixel outside board")?;
        state.set_pixel(pixel, index)?;
        self.notify(Event::Pixel(pixel, String::new()));
        drop(state);
        Ok(())
    }

    pub(super) async fn paint(&self, attempt: Attempt<'_>) -> Result<Reply> {
        let eligibility = self.state.lock().await.check(attempt);
        if let Err(rejection) = eligibility {
            return Ok(rejection);
        }
        let pixel = attempt.pixel;
        let epoch = attempt.challenge.epoch;
        let nonce = attempt.nonce;
        let zeros = task::spawn_blocking(move || leading_zeros(pixel, epoch, nonce)).await??;
        if zeros < u32::from(BITS) {
            return Ok(Reply::Invalid("Invalid proof of work".into()));
        }
        if zeros < u32::from(attempt.challenge.bits) {
            return Ok(Reply::Conflict(Conflict::default()));
        }
        self.commit(attempt).await
    }

    async fn commit(&self, attempt: Attempt<'_>) -> Result<Reply> {
        // Hashing runs outside the lock. Recheck after a concurrent write or rotation.
        let mut state = self.state.lock().await;
        let proof = match state.check(attempt) {
            Ok(proof) => proof,
            Err(rejection) => return Ok(rejection),
        };
        state.set_pixel(attempt.pixel, proof.1)?;
        ensure!(state.spent.insert(proof), "Proof already committed");
        self.notify(Event::Pixel(attempt.pixel, attempt.name.into()));
        // Keep notifications in the same order as writes.
        drop(state);
        Ok(Reply::Accepted)
    }
}

#[expect(
    clippy::little_endian_bytes,
    reason = "Canvas specifies little-endian coordinates and nonce in the Argon2id input"
)]
fn leading_zeros(pixel: Pixel, epoch: [u8; 16], nonce: u64) -> Result<u32> {
    let mut message = [0_u8; 15];
    let (coords, rest) = message.split_at_mut(4);
    let (column, row) = coords.split_at_mut(2);
    let (rgb, tail) = rest.split_at_mut(3);
    column.copy_from_slice(&pixel.x.to_le_bytes());
    row.copy_from_slice(&pixel.y.to_le_bytes());
    rgb.copy_from_slice(&pixel.rgb);
    tail.copy_from_slice(&nonce.to_le_bytes());
    let cost = Params::new(KIB, 1, 1, Some(32))
        .map_err(|err| anyhow::anyhow!("Synthetic work parameters: {err}"))?;
    let mut hash = [0; 32];
    Argon2::new(Algorithm::Argon2id, Version::V0x13, cost)
        .hash_password_into(&message, &epoch, &mut hash)
        .map_err(|err| anyhow::anyhow!("Synthetic proof verification failed: {err}"))?;
    // Synthetic heat is capped at four, so every supported target fits in one byte.
    let [first, ..] = hash;
    Ok(first.leading_zeros())
}
