//! Bounded LAN discovery and work transport.

mod coordinator;
mod discovery;
mod transport;
mod wire;
mod worker;

mod protocol;

use anyhow::Result;
use discovery::{Browser, Lan, Leader};
use model::{Node, Outcome, Work};
use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant as Clock},
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinSet};

pub use discovery::interfaces;

const VERSION: u32 = 1;
const MAX_PEERS: usize = 64;
const HEARTBEAT: Duration = Duration::from_secs(1);
// Tolerate a brief Wi-Fi outage without exceeding a normal 12 s work lease.
const DEAD: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(2);

/// Messages delivered in order to the local engine.
#[derive(Debug)]
pub enum Event {
    /// A compatible stream has been established.
    Online(Node),
    /// The connection ended; cancel outstanding work for this ID.
    Offline(String),
    /// Latest remote measurements, including measured network latency.
    Stats(Node),
    /// An empty batch invalidates the current lease.
    Assigned {
        /// Work in this lease.
        items: Vec<Work>,
        /// Absolute worker-local deadline, including time in the event queue.
        until: Clock,
    },
    /// An enqueued offer could not be delivered to the expected worker session.
    Declined {
        /// Stable worker ID.
        node: String,
        /// Generation of the first work in the refused batch.
        generation: u64,
        /// First work ID, to avoid revoking a newer lease.
        #[expect(
            clippy::min_ident_chars,
            reason = "the engine matches this field against Work::id and Outcome::id"
        )]
        id: u64,
    },
    /// Valid, in-lease results; proof verification belongs to the engine.
    Results {
        /// Stable worker ID.
        node: String,
        /// Completed computations.
        items: Vec<Outcome>,
    },
    /// True pauses issuance and publication. False permits a manual Resume only.
    Conflict(bool),
    /// Operator-facing diagnostic.
    Notice(String),
}

/// Commands accepted by the local transport.
#[derive(Debug)]
pub enum Command {
    /// Session-bound lease constructed only by [`Link::assign`].
    Assign(Offer),
    /// Return outcomes from the current worker lease.
    Return(Vec<Outcome>),
    /// Update local capabilities and measurements.
    Stats(Node),
    /// Revoke all coordinator leases.
    Cancel,
}

/// An opaque command tied to one connection and the engine's monotonic deadline.
#[derive(Debug)]
pub struct Offer {
    node: String,
    session: Arc<str>,
    batch: Vec<Work>,
    until: Clock,
}

type Sessions = BTreeMap<String, Arc<str>>;

// Each input fence is raised before the network actor receives its message.
// Each clear is retired in FIFO order only after the engine observes the pause.
#[derive(Default)]
struct Latch {
    in_flight: usize,
    active: bool,
    clears: usize,
}

#[derive(Clone, Copy)]
enum Signal {
    Detected,
    Admitted,
    Changed(bool),
}

#[derive(Default)]
struct Shared {
    // Held only while updating or cloning one session key, never across .await.
    sessions: Mutex<Sessions>,
    blocked: Arc<AtomicBool>,
    latch: Mutex<Latch>,
}

impl Shared {
    fn signal(&self, signal: Signal) {
        let Ok(mut latch) = self.latch.lock() else {
            self.blocked.store(true, Ordering::Release);
            return;
        };
        self.blocked.store(true, Ordering::Release);
        match signal {
            Signal::Detected => latch.in_flight = latch.in_flight.saturating_add(1),
            Signal::Admitted => {
                latch.in_flight = latch.in_flight.saturating_sub(1);
                latch.active = true;
            }
            Signal::Changed(active) => {
                latch.active = active;
                if !active {
                    latch.clears = latch.clears.saturating_add(1);
                }
            }
        }
    }

    fn connect(&self, identity: &str, session: Arc<str>) {
        if let Ok(mut sessions) = self.sessions.lock() {
            let _ = sessions.insert(identity.into(), session);
        }
    }

    fn disconnect(&self, identity: &str) {
        if let Ok(mut sessions) = self.sessions.lock() {
            let _ = sessions.remove(identity);
        }
    }
}

/// A running cluster endpoint. Dropping it cancels discovery, streams and listener.
#[expect(
    clippy::partial_pub_fields,
    reason = "the engine owns both channels, but cannot detach network tasks"
)]
pub struct Link {
    /// Reliable lifecycle and work events, plus best-effort measurements.
    pub events: mpsc::Receiver<Event>,
    /// Bounded engine-to-transport input.
    pub commands: mpsc::Sender<Command>,
    tasks: JoinSet<()>,
    shared: Arc<Shared>,
}

type Updates = mpsc::Receiver<Vec<Leader>>;
type Events = mpsc::Sender<Event>;

struct Engine {
    shared: Arc<Shared>,
    local: Node,
    events: Events,
    commands: mpsc::Receiver<Command>,
}

impl Engine {
    fn stats(&mut self, node: Node) {
        if self.local.id == node.id && wire::validate(&node).is_ok() {
            self.local = node;
        }
    }

    fn notice(&self, message: &str) {
        let _ = self.events.try_send(Event::Notice(message.into()));
    }

    async fn offline(&self, identity: String, reason: transport::Disconnect) {
        let detail = Event::Notice(format!("LAN {identity}: {reason}"));
        let _ = self.events.send(Event::Offline(identity)).await;
        let _ = self.events.send(detail).await;
    }
}

fn launch(
    local: Node,
    lan: Lan,
    listener: Option<TcpListener>,
    updates: Updates,
) -> (Link, Events) {
    let (sender, events) = mpsc::channel(128);
    let (commands, receiver) = mpsc::channel(64);
    let shared = Arc::new(Shared::default());
    let engine = Engine {
        shared: Arc::clone(&shared),
        local,
        events: sender.clone(),
        commands: receiver,
    };
    let tasks = run(engine, lan, listener, updates);
    (
        Link {
            events,
            commands,
            tasks,
            shared,
        },
        sender,
    )
}

fn run(engine: Engine, lan: Lan, listener: Option<TcpListener>, updates: Updates) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    if let Some(socket) = listener {
        let (incoming, joins) = mpsc::channel(32);
        if !updates.is_empty() {
            engine.shared.signal(Signal::Detected);
        }
        let shared = Arc::clone(&engine.shared);
        let _ = tasks.spawn(transport::serve(lan, socket, incoming, shared));
        let _ = tasks.spawn(coordinator::run(engine, updates, joins));
    } else {
        let _ = tasks.spawn(worker::run(engine, lan, updates));
    }
    tasks
}

/// Start a coordinator or a worker on a private IPv4 LAN.
///
/// An explicit loopback address isolates local runs. If no suitable LAN exists,
/// automatic selection falls back to loopback. Discovery failure is diagnostic,
/// not fatal to a solo coordinator.
///
/// # Errors
/// Returns an error for invalid identity, ambiguous or unavailable network,
/// or failure to bind the coordinator listener.
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "the engine selects the coordinator role using its boolean CLI flag"
)]
pub async fn start(local: Node, coordinator: bool, interface: Option<Ipv4Addr>) -> Result<Link> {
    wire::validate(&local)?;
    let lan = discovery::select(interface)?;
    let listener = if coordinator {
        Some(TcpListener::bind((lan.address, 0)).await?)
    } else {
        None
    };
    endpoint(local, lan, listener, discovery::SERVICE).await
}

async fn endpoint(
    local: Node,
    lan: Lan,
    listener: Option<TcpListener>,
    service: &str,
) -> Result<Link> {
    let port = listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?
        .map(|addr| addr.port());
    let (sender, receiver) = mpsc::channel(8);
    let discovery = Browser::open(lan, &local.id, port, service).await;
    if let Ok(browser) = &discovery {
        browser.initial(&sender)?;
    }
    let (mut link, events) = launch(local, lan, listener, receiver);
    link.discover(discovery, sender, events);
    Ok(link)
}

type Announcements = mpsc::Sender<Vec<Leader>>;

impl Link {
    /// True while a split prevents publication and scheduling.
    #[must_use]
    pub fn blocked(&self) -> bool {
        self.shared.blocked.load(Ordering::Acquire)
    }

    /// Read-only publication fence for queued dispatchers. Load with `Acquire`.
    #[must_use]
    pub fn block_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.blocked)
    }

    /// Acknowledge exactly once for each received `Event::Conflict(false)`.
    /// Returns false when a newer conflict still prevents manual resumption.
    #[must_use]
    pub fn acknowledge_clear(&self) -> bool {
        let Ok(mut latch) = self.shared.latch.lock() else {
            return false;
        };
        if latch.clears == 0 {
            return false;
        }
        latch.clears = latch.clears.saturating_sub(1);
        if latch.active || latch.in_flight != 0 || latch.clears != 0 {
            return false;
        }
        self.shared.blocked.store(false, Ordering::Release);
        true
    }

    fn offer(&self, node: String, batch: Vec<Work>, until: Clock) -> Option<Offer> {
        let ttl = until.checked_duration_since(Clock::now())?;
        if self.blocked()
            || !(1..=64).contains(&batch.len())
            || ttl > Duration::from_secs(30)
            || ttl.is_zero()
        {
            return None;
        }
        let session = self.shared.sessions.lock().ok()?.get(&node)?.clone();
        Some(Offer {
            node,
            session,
            batch,
            until,
        })
    }

    /// Enqueue a lease for the currently connected session, never its replacement.
    /// False means rejection before enqueue. Later rejection produces [`Event::Declined`].
    #[must_use]
    pub fn assign(&self, node: String, batch: Vec<Work>, until: Clock) -> bool {
        self.offer(node, batch, until)
            .is_some_and(|offer| self.commands.try_send(Command::Assign(offer)).is_ok())
    }

    fn discover(&mut self, discovery: Result<Browser>, sender: Announcements, events: Events) {
        match discovery {
            Ok(mut browser) => {
                browser.attach(Arc::clone(&self.shared));
                let _ = self.tasks.spawn(browser.run(sender, events));
            }
            Err(error) => {
                let _ = events.try_send(Event::Notice(format!(
                    "mDNS unavailable: {error}; check multicast"
                )));
            }
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.shared.blocked.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;
