//! Bounded LAN discovery and work transport.

mod coordinator;
mod discovery;
mod transport;
mod wire;
mod worker;

mod protocol;

use anyhow::Result;
use discovery::{Browser, Lan, Leader};
use model::{BatchKey, Node, Outcome, WINDOW, WaitReason, Work};
use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant as Clock},
};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc},
    task::JoinSet,
    time::Instant,
};

pub use discovery::interfaces;

/// LAN protocol version advertised by discovery and required on every gRPC frame.
pub const VERSION: u32 = 3;
const MAX_PEERS: usize = 64;
const HEARTBEAT: Duration = Duration::from_secs(1);
const MEASUREMENTS: Duration = Duration::from_millis(250);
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
    /// Latest remote measurements, including the last known RTT for scheduling.
    Stats(Node),
    /// One fresh round-trip sample from a validated pong, delivered best effort.
    Heartbeat {
        /// Remote node ID established by this stream's handshake.
        node: String,
        /// Time between sending the probe and receiving its matching reply.
        rtt: Duration,
    },
    /// A live worker requests one refill, replacing any earlier demand.
    Pull {
        /// Stable worker ID.
        node: String,
        /// Desired total window depth, including active leases. Zero withdraws.
        slots: u32,
    },
    /// Revoke only this batch on the worker, leaving its siblings intact.
    Expired(BatchKey),
    /// An empty batch invalidates all leases in this session.
    Assigned {
        /// Work in this lease.
        items: Vec<Work>,
        /// Absolute worker-local deadline, including time in the event queue.
        until: Clock,
    },
    /// The coordinator never queued this assignment on the worker stream.
    Undelivered {
        /// Stable worker ID.
        node: String,
        /// Identity of the unsent batch in this session.
        batch: BatchKey,
    },
    /// The worker refused a delivered lease or returned invalid results.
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

// Tied to one connection and the engine's monotonic deadline.
#[derive(Debug)]
struct Offer {
    node: String,
    session: Weak<str>,
    epoch: u64,
    batch: Vec<Work>,
    until: Clock,
}

// Only the connected worker owns a strong session token. Neither an unread
// Online event nor queued offers may keep an already closed stream eligible.
enum Delivery {
    Online(Node, Weak<str>),
    Worker(Event, Weak<worker::Replies>),
    Pull(coordinator::Demand),
    Event(Event),
}

impl From<Event> for Delivery {
    fn from(event: Event) -> Self {
        Self::Event(event)
    }
}

// Stamp before waiting for a bounded channel slot, not after admission.
struct QueuedEvent {
    delivery: Delivery,
    emitted: Instant,
}

impl QueuedEvent {
    fn new(delivery: Delivery) -> Self {
        Self {
            delivery,
            emitted: Instant::now(),
        }
    }
}

impl From<Event> for QueuedEvent {
    fn from(event: Event) -> Self {
        Self::new(event.into())
    }
}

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
    latest: Mutex<Option<Node>>,
    epoch: AtomicU64,
    cancelled: Notify,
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
}

/// A running cluster endpoint. Dropping it cancels discovery, streams and listener.
pub struct Link {
    events: mpsc::Receiver<QueuedEvent>,
    sessions: Sessions,
    replies: Weak<worker::Replies>,
    offers: Offers,
    tasks: JoinSet<()>,
    shared: Arc<Shared>,
}

type Sessions = BTreeMap<String, Weak<str>>;
type Offers = Option<mpsc::Sender<Offer>>;
type Endpoint = (JoinSet<()>, Offers);
type Updates = mpsc::Receiver<Vec<Leader>>;
type Events = mpsc::Sender<QueuedEvent>;

struct Engine {
    shared: Arc<Shared>,
    local: Node,
    events: Events,
}

impl Engine {
    const fn pause(local: &mut Node) {
        local.job_active = false;
        local.busy = false;
        local.inflight = 0;
        local.reserve_ms = 0;
        local.wait_reason = WaitReason::Unknown;
    }

    fn refresh(&mut self) {
        let latest = self
            .shared
            .latest
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        if let Some(node) = latest
            && self.local.id == node.id
            && wire::validate(&node).is_ok()
        {
            self.local = node;
        }
    }

    fn measurements(&self, event: Event) {
        // Leave the last slots for a full window of work and a control event.
        if self.events.capacity() > WINDOW + 1 {
            let _ = self.events.try_send(event.into());
        }
    }

    fn versions(&self, leaders: &[Leader]) {
        if let Some(peer) = leaders.iter().find(|peer| peer.version != VERSION) {
            self.incompatible("coordinator", peer.version);
        }
    }

    fn incompatible(&self, role: &str, version: u32) {
        let _ = self.events.try_send(Event::Notice(format!(
            "Incompatible {role} protocol version: LAN v{version}; upgrade all nodes to LAN v{VERSION}"
        )).into());
    }

    fn notice(&self, message: &str) {
        let _ = self.events.try_send(Event::Notice(message.into()).into());
    }

    fn offline(identity: String, reason: transport::Disconnect) -> [Event; 2] {
        let detail = Event::Notice(format!("LAN {identity}: {reason}"));
        [Event::Offline(identity), detail]
    }
}

fn launch(
    local: Node,
    lan: Lan,
    listener: Option<TcpListener>,
    updates: Updates,
) -> (Link, Events) {
    let (sender, events) = mpsc::channel(128);
    let shared = Arc::new(Shared::default());
    let engine = Engine {
        shared: Arc::clone(&shared),
        local,
        events: sender.clone(),
    };
    let (tasks, offers) = run(engine, lan, listener, updates);
    (
        Link {
            events,
            sessions: BTreeMap::new(),
            replies: Weak::new(),
            offers,
            tasks,
            shared,
        },
        sender,
    )
}

fn run(engine: Engine, lan: Lan, listener: Option<TcpListener>, updates: Updates) -> Endpoint {
    let mut tasks = JoinSet::new();
    if let Some(socket) = listener {
        let (incoming, joins) = mpsc::channel(32);
        if !updates.is_empty() {
            engine.shared.signal(Signal::Detected);
        }
        let shared = Arc::clone(&engine.shared);
        let _ = tasks.spawn(transport::serve(lan, socket, incoming, shared));
        let (sender, offers) = mpsc::channel(MAX_PEERS * WINDOW);
        let _ = tasks.spawn(coordinator::run(engine, updates, joins, offers));
        (tasks, Some(sender))
    } else {
        let _ = tasks.spawn(worker::run(engine, lan, updates));
        (tasks, None)
    }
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
    /// Receive the next reliable event or best-effort measurement.
    /// A worker becomes assignable only on receipt of its own [`Event::Online`].
    /// Cancel-safe: session changes are synchronous after the channel receive.
    pub async fn recv(&mut self) -> Option<Event> {
        self.recv_timed().await.map(|(event, _)| event)
    }

    /// Like [`Self::recv`], with the local delay since emission, including any
    /// wait for channel capacity. Filtered requests yield no event or sample.
    /// Cancel-safe: only stale requests can be discarded before the next await.
    pub async fn recv_timed(&mut self) -> Option<(Event, Duration)> {
        loop {
            let queued = self.events.recv().await?;
            if let Some(event) = self.deliver(queued.delivery) {
                return Some((event, queued.emitted.elapsed()));
            }
        }
    }

    fn deliver(&mut self, delivery: Delivery) -> Option<Event> {
        match delivery {
            Delivery::Online(node, session) => {
                let _ = self.sessions.insert(node.id.clone(), session);
                Some(Event::Online(node))
            }
            Delivery::Worker(event, replies) => {
                self.replies = replies;
                Some(event)
            }
            Delivery::Pull(request) => request.current(&self.shared),
            Delivery::Event(event) => {
                if let Event::Offline(identity) = &event {
                    let _ = self.sessions.remove(identity);
                }
                Some(event)
            }
        }
    }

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
        let session = self.sessions.get(&node)?;
        if session.strong_count() == 0 {
            return None;
        }
        Some(Offer {
            node,
            session: session.clone(),
            epoch: self.shared.epoch.load(Ordering::Acquire),
            batch,
            until,
        })
    }

    /// Enqueue a lease for the currently connected session, never its replacement.
    /// False means rejection before enqueue. A failed dispatch produces
    /// [`Event::Undelivered`]; refusal by the worker produces [`Event::Declined`].
    #[must_use]
    pub fn assign(&self, node: String, batch: Vec<Work>, until: Clock) -> bool {
        let Some(sender) = &self.offers else {
            return false;
        };
        self.offer(node, batch, until)
            .is_some_and(|offer| sender.try_send(offer).is_ok())
    }

    /// Replace the pending local measurements without competing with assignments.
    /// False means the network actor cannot accept updates.
    #[must_use]
    pub fn advertise(&self, node: Node) -> bool {
        if self.events.is_closed() {
            return false;
        }
        let Ok(mut latest) = self.shared.latest.lock() else {
            return false;
        };
        *latest = Some(node);
        true
    }

    fn responses(&self) -> Option<Arc<worker::Replies>> {
        if self.blocked() {
            return None;
        }
        self.replies.upgrade()
    }

    /// Request a single refill to `slots` total outstanding leases, or withdraw
    /// with zero. Replaces any unsent request without waiting for queue space.
    /// False for invalid depths, coordinators, disconnected or fenced workers.
    #[must_use]
    pub fn pull(&self, slots: u32) -> bool {
        wire::valid_slots(slots) && self.responses().is_some_and(|replies| replies.pull(slots))
    }

    /// Queue a full, ordered reply in the worker lease's own slot without waiting.
    /// False means the batch is invalid, stale, already answered or disconnected.
    #[must_use]
    pub fn return_batch(&self, answers: Vec<Outcome>) -> bool {
        self.responses()
            .is_some_and(|replies| replies.complete(answers))
    }

    /// Refuse one live worker lease, without cancelling its sibling.
    /// False means no matching unanswered lease is available.
    #[must_use]
    pub fn decline(&self, key: BatchKey) -> bool {
        self.responses()
            .is_some_and(|replies| replies.submit(key, None))
    }

    /// Fence all earlier offers and wake the coordinator even if its queue is full.
    /// False means this endpoint is not a running coordinator.
    #[must_use]
    pub fn cancel(&self) -> bool {
        if self.offers.as_ref().is_none_or(mpsc::Sender::is_closed) {
            return false;
        }
        if let Ok(mut latest) = self.shared.latest.lock()
            && let Some(node) = latest.as_mut()
        {
            Engine::pause(node);
        }
        let _ = self.shared.epoch.fetch_add(1, Ordering::AcqRel);
        self.shared.cancelled.notify_one();
        true
    }

    fn discover(&mut self, discovery: Result<Browser>, sender: Announcements, events: Events) {
        match discovery {
            Ok(mut browser) => {
                browser.attach(Arc::clone(&self.shared));
                let _ = self.tasks.spawn(browser.run(sender, events));
            }
            Err(error) => {
                let _ = events.try_send(
                    Event::Notice(format!("mDNS unavailable: {error}; check multicast")).into(),
                );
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
