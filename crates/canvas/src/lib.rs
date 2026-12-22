//! Canvas clients and loopback simulator.

mod live;
mod simulation;
mod simulator;

use anyhow::{Result, bail, ensure};
use core::time::Duration;
use live::Remote;
use model::{Board, Challenge, HttpMode, Pixel, TransportStats};
use serde::{Deserialize, Serialize};
use simulation::Simulation;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};

#[derive(Clone, Copy)]
struct Attempt<'author> {
    pixel: Pixel,
    challenge: Challenge,
    nonce: u64,
    name: &'author str,
}

pub use live::{
    failure_kind, forbidden, http_status, orderly_shutdown, retry_after, transport_failure,
};
pub use simulator::serve;

const MAX_REQUESTS: usize = 1024;

fn request_ceiling() -> usize {
    #[cfg(unix)]
    let open_files = {
        use rustix::process::{Resource, getrlimit};
        getrlimit(Resource::Nofile)
            .current
            .and_then(|count| usize::try_from(count).ok())
            .unwrap_or(usize::MAX)
    };
    #[cfg(not(unix))]
    let open_files = usize::MAX;
    request_limit(open_files)
}

fn request_limit(open_files: usize) -> usize {
    // 128 established/handshaking LAN connections plus 64 for discovery,
    // SQLite, DNS, feed, idle sockets and control traffic.
    open_files
        .saturating_sub(192)
        .div_euclid(2)
        .clamp(1, MAX_REQUESTS)
}

/// Event metadata. Work must use a fresh per-pixel challenge instead of these defaults.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Config {
    /// Default difficulty before heat.
    pub base_bits: u8,
    /// Announced memory cost in KiB; may differ from the current epoch.
    pub pow_kib: u32,
    /// Event end time as reported by the server.
    pub ends_at: String,
    /// Whether the board is closed for writing.
    pub read_only: bool,
}

/// Optional diagnostics from a rejected write, never a substitute for a fresh challenge.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Conflict {
    /// Price advertised by the server, if present.
    pub bits: Option<u8>,
    /// Bounded text from the server's error or message field, without control characters.
    pub reason: Option<String>,
}

/// Explicit outcomes of a single paint attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// The server confirmed the write.
    Accepted,
    /// The request or proof was invalid.
    Invalid(String),
    /// The server no longer accepts writes. Includes a bounded, sanitized reason.
    Closed(String),
    /// Stale, duplicate or repriced work.
    Conflict(Conflict),
    /// Suspend all writes for at least this long.
    Limited(Duration),
    /// HTTP 5xx; reconcile before retrying.
    Server(u16),
}

/// Ordered board notifications.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Update {
    /// The subscription is active. Start the snapshot now and buffer following changes.
    Connected,
    /// The server forbade the handshake. Stop instead of reconnecting.
    Forbidden,
    /// Wait at least this long before reconnecting or issuing further requests.
    Limited(Duration),
    /// Replace this pixel.
    Pixel(Pixel),
    /// Discard cached state and fetch another snapshot.
    Reload,
}

/// A fixed destination; clones share the same board or connection pool.
#[derive(Clone)]
pub struct Client(Backend);

#[derive(Clone)]
enum Backend {
    Http(Arc<Remote>),
    Dry(Arc<Simulation>),
}

/// An in-pass RGB read, split at the point where the coordinator must
/// recheck the event and any limits received while loading the configuration.
pub struct Refresh {
    config: Config,
    size: (u32, u32),
    source: Source,
}

enum Source {
    Remote(Arc<Remote>, usize),
    Local(Board),
}

impl Refresh {
    /// Latest event metadata, available before requesting the board.
    #[must_use]
    pub const fn config(&self) -> &Config {
        &self.config
    }

    /// Width and height of the board advertised by the configuration.
    #[must_use]
    pub const fn size(&self) -> (u32, u32) {
        self.size
    }

    /// Fetch colors only. Heat is used at placement, never during a pass.
    ///
    /// # Errors
    /// Propagates transport errors, invalid lengths and server refusals.
    pub async fn read(self) -> Result<Board> {
        let (remote, count) = match self.source {
            Source::Local(board) => return Ok(board),
            Source::Remote(remote, count) => (remote, count),
        };
        let mut rgb = vec![[0; 3]; count];
        remote.read_colors(&mut rgb).await?;
        Ok(Board {
            width: self.size.0,
            height: self.size.1,
            rgb,
            heat: None,
        })
    }
}

impl Client {
    /// Per-operation ceiling, accounting for the local socket budget.
    #[must_use]
    pub fn request_ceiling(&self) -> usize {
        match self.0 {
            Backend::Http(_) => request_ceiling(),
            Backend::Dry(_) => MAX_REQUESTS,
        }
    }

    /// Prepare the official HTTPS/WSS client. `mode` applies only to REST.
    ///
    /// # Errors
    /// Returns an error if transport initialization fails.
    pub fn live(mode: HttpMode) -> Result<Self> {
        Ok(Self(Backend::Http(Arc::new(Remote::live(mode)?))))
    }

    /// Prepare a loopback simulator client. Only explicit HTTP/2 uses cleartext h2c.
    ///
    /// # Errors
    /// Rejects non-loopback destinations and transport initialization failures.
    pub fn local(base: &str, mode: HttpMode) -> Result<Self> {
        Ok(Self(Backend::Http(Arc::new(Remote::local(base, mode)?))))
    }

    /// Copy the last REST response versions, leaving failure counts and requested mode intact.
    pub fn observe_protocol(&self, stats: &mut TransportStats) {
        if let Backend::Http(remote) = &self.0 {
            remote.observe_protocol(stats);
        }
    }

    /// Start a new pass on an existing pool without reporting the prior pass's versions.
    pub fn reset_protocols(&self) {
        if let Backend::Http(remote) = &self.0 {
            remote.reset_protocols();
        }
    }

    /// Create an independent, deterministic in-memory board without network capabilities.
    #[must_use]
    pub fn dry() -> Self {
        Self(Backend::Dry(Arc::new(Simulation::new())))
    }

    /// Restore the RGB pixels of a resumed dry run before the first subscription.
    ///
    /// # Errors
    /// Rejects network clients, a mismatched board or any prior call to [`Self::listen`].
    pub async fn restore_dry(&self, board: &Board) -> Result<()> {
        match &self.0 {
            Backend::Dry(simulation) => simulation.restore(board).await,
            Backend::Http(_) => bail!("Only an in-memory dry run can restore pixels"),
        }
    }

    /// Fetch event settings, RGB pixels and the optional heat map.
    ///
    /// # Errors
    /// Fails on a missing or invalid config or board.
    pub async fn snapshot(&self) -> Result<(Config, Board)> {
        match &self.0 {
            Backend::Http(remote) => remote.snapshot().await,
            Backend::Dry(board) => Ok(board.snapshot().await),
        }
    }

    /// Prepare a refresh without starting any follow-up HTTP requests.
    ///
    /// # Errors
    /// Returns server refusals, invalid configurations and transport errors.
    pub async fn refresh(&self) -> Result<Refresh> {
        match &self.0 {
            Backend::Http(remote) => remote.prepare_refresh().await,
            Backend::Dry(simulation) => {
                let (config, board) = simulation.snapshot().await;
                Ok(Refresh {
                    config,
                    size: (board.width, board.height),
                    source: Source::Local(board),
                })
            }
        }
    }

    /// Fetch the current epoch and price for one pixel.
    ///
    /// # Errors
    /// Fails on a request error or unsupported work parameters.
    pub async fn challenge(&self, pixel: Pixel) -> Result<Challenge> {
        match &self.0 {
            Backend::Http(remote) => remote.challenge(pixel).await,
            Backend::Dry(board) => board.challenge(pixel).await,
        }
    }

    /// Skip optional 409 diagnostics for writes already started on this client or its clones.
    /// Does not cancel requests or affect writes started after this call.
    pub fn stop_diagnostics(&self) {
        if let Backend::Http(remote) = &self.0 {
            remote.stop_diagnostics();
        }
    }

    /// Submit once. Cancellation after sending leaves the outcome unknown.
    ///
    /// # Errors
    /// A transport failure or unexpected response requires board reconciliation.
    #[expect(
        clippy::too_many_arguments,
        reason = "Fixed coordinator API: one pixel, its challenge, nonce and attribution"
    )]
    pub async fn paint(
        &self,
        pixel: Pixel,
        challenge: Challenge,
        nonce: u64,
        name: &str,
    ) -> Result<Reply> {
        if !valid_name(name) {
            return Ok(Reply::Invalid("Invalid Canvas name".into()));
        }
        let attempt = Attempt {
            pixel,
            challenge,
            nonce,
            name,
        };
        match &self.0 {
            Backend::Http(remote) => remote.paint(attempt).await,
            Backend::Dry(board) => board.paint(attempt).await,
        }
    }

    /// Subscribe in the current Tokio runtime. Wait for [`Update::Connected`] before syncing.
    /// Drain the channel even after closure: a failed handshake may carry a terminal refusal.
    /// A closed channel invalidates both the subscription and any in-flight snapshot.
    ///
    /// # Panics
    /// Panics if called outside a Tokio runtime.
    #[must_use]
    pub fn listen(&self) -> mpsc::Receiver<Update> {
        let (sender, receiver) = mpsc::channel(1024);
        match &self.0 {
            Backend::Http(remote) => {
                let source = Arc::clone(remote);
                let _listener = tokio::spawn(async move {
                    tokio::select! {
                        () = sender.closed() => {}
                        _ = source.listen(&sender) => {}
                    }
                });
            }
            Backend::Dry(board) => {
                let _listener = tokio::spawn(relay(board.subscribe(), sender));
            }
        }
        receiver
    }
}

async fn relay(mut events: broadcast::Receiver<simulation::Event>, sender: mpsc::Sender<Update>) {
    if sender.try_send(Update::Connected).is_err() {
        return;
    }
    loop {
        let event = tokio::select! {
            () = sender.closed() => return,
            incoming = events.recv() => incoming,
        };
        let update = match event {
            Ok(simulation::Event::Pixel(pixel, _)) => Update::Pixel(pixel),
            Ok(simulation::Event::Reload) => Update::Reload,
            Ok(simulation::Event::Disconnect) | Err(_) => return,
        };
        if sender.try_send(update).is_err() {
            return;
        }
    }
}

fn valid_name(name: &str) -> bool {
    name.len() <= 16
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b' ' | b'_' | b'.' | b'-'))
}

fn validate_work(bits: u8, kib: u32) -> Result<()> {
    ensure!(
        (1..=34).contains(&bits),
        "Unsupported Canvas difficulty: {bits}"
    );
    ensure!(
        (64..=64 * 1024).contains(&kib) && kib.is_power_of_two(),
        "Unsupported Canvas memory: {kib} KiB"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
