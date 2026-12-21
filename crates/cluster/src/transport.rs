use crate::{
    CONNECT, DEAD, Event, HEARTBEAT, Lan, MAX_PEERS, MEASUREMENTS, Shared, Signal, VERSION,
    protocol::{
        self,
        cluster_client::ClusterClient,
        cluster_server::{Cluster, ClusterServer},
        frame::Payload,
    },
    wire,
};
use anyhow::{Result, ensure};
use hyper::server::conn::http2;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use model::{Node, WINDOW};
use std::{error::Error, fmt, net::SocketAddr, sync::Arc};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc::{self, error::TrySendError},
    task::JoinSet,
    time::{Instant, Interval, MissedTickBehavior, interval, timeout},
};
use tokio_stream::{StreamExt as _, adapters::FilterMap, wrappers::ReceiverStream};
use tonic::{
    Request, Response, Status, Streaming,
    transport::{Channel, Endpoint},
};

const MAX_FRAME: usize = 16 * 1024;

// Operator diagnostics must never render untrusted gRPC status text or frame data.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Disconnect {
    Closed,
    Transport,
    Timeout,
    Congested,
    Protocol,
}

impl fmt::Display for Disconnect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "gRPC stream closed",
            Self::Transport => "gRPC transport error",
            Self::Timeout => "heartbeat timed out",
            Self::Congested => "gRPC output queue stalled",
            Self::Protocol => "invalid protocol frame or session",
        })
    }
}

impl Error for Disconnect {}

impl From<anyhow::Error> for Disconnect {
    fn from(error: anyhow::Error) -> Self {
        if error.is::<Status>() {
            return Self::Transport;
        }
        error.downcast().unwrap_or(Self::Protocol)
    }
}

pub(crate) fn enqueue<Message>(
    output: &mpsc::Sender<Message>,
    encode: impl FnOnce() -> Message,
) -> Result<bool> {
    match output.try_reserve() {
        Ok(slot) => {
            slot.send(encode());
            Ok(true)
        }
        Err(TrySendError::Full(())) => Ok(false),
        Err(TrySendError::Closed(())) => anyhow::bail!(Disconnect::Closed),
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Tick {
    Heartbeat,
    Stats,
}

pub(crate) struct Timers {
    heartbeat: Interval,
    measurements: Interval,
}

impl Timers {
    pub(crate) fn new() -> Self {
        let mut heartbeat = interval(HEARTBEAT);
        let mut measurements = interval(MEASUREMENTS);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        measurements.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            heartbeat,
            measurements,
        }
    }

    /// Cancel-safe: interval ticks are consumed only when their branch wins.
    pub(crate) async fn next(&mut self) -> Tick {
        tokio::select! {
            _=self.heartbeat.tick()=>Tick::Heartbeat,
            _=self.measurements.tick()=>Tick::Stats,
        }
    }
}

#[derive(Default)]
enum Probe {
    #[default]
    Idle,
    Queued(Instant),
    Blocked(Instant),
}

#[derive(Default)]
pub(crate) struct Heartbeat {
    nonce: u64,
    probe: Probe,
    reply: Option<u64>,
    rtt_ms: f64,
}

impl Heartbeat {
    pub(crate) const fn rtt_ms(&self) -> f64 {
        self.rtt_ms
    }

    pub(crate) fn respond<Message>(
        &mut self,
        output: &mpsc::Sender<Message>,
        token: u64,
        encode: impl FnOnce(Payload) -> Message,
    ) -> Result<()> {
        let sent = enqueue(output, || encode(Payload::Pong(token)))?;
        self.reply = (!sent).then_some(token);
        Ok(())
    }

    fn due(&self) -> Result<bool> {
        match self.probe {
            Probe::Idle => (),
            Probe::Blocked(since) => ensure!(since.elapsed() < DEAD, Disconnect::Congested),
            Probe::Queued(sent) => {
                ensure!(sent.elapsed() < DEAD, Disconnect::Timeout);
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn tick<Message>(
        &mut self,
        output: &mpsc::Sender<Message>,
        encode: impl Fn(Payload) -> Message,
    ) -> Result<()> {
        ensure!(!output.is_closed(), Disconnect::Closed);
        if let Some(token) = self.reply {
            self.respond(output, token, &encode)?;
        }
        if !self.due()? {
            return Ok(());
        }
        let nonce = self.nonce.wrapping_add(1);
        if !enqueue(output, || encode(Payload::Ping(nonce)))? {
            if matches!(self.probe, Probe::Idle) {
                self.probe = Probe::Blocked(Instant::now());
            }
            return Ok(());
        }
        self.nonce = nonce;
        self.probe = Probe::Queued(Instant::now());
        Ok(())
    }

    pub(crate) fn pong(&mut self, token: u64, identity: &str) -> Result<Event> {
        ensure!(token == self.nonce, "stale heartbeat");
        let Probe::Queued(sent) = self.probe else {
            anyhow::bail!("unexpected heartbeat");
        };
        let elapsed = sent.elapsed();
        ensure!(elapsed < DEAD, Disconnect::Timeout);
        self.rtt_ms = elapsed.as_secs_f64() * 1000.0;
        self.probe = Probe::Idle;
        Ok(Event::Heartbeat {
            node: identity.into(),
            rtt: elapsed,
        })
    }
}

// Measurements are best effort: leave room for both leases and a control frame.
pub(crate) fn stats<Message>(
    output: &mpsc::Sender<Message>,
    local: &Node,
    encode: impl FnOnce(Payload) -> Message,
) -> Result<()> {
    if output.capacity() > WINDOW + 1 {
        let _ = enqueue(output, || encode(Payload::Stats(wire::peer(local))))?;
    }
    Ok(())
}

type Queued = (protocol::Frame, Option<Instant>);
type Pending = Result<Queued, Status>;
type ResponseFrame = Result<protocol::Frame, Status>;
type Encode = fn(Pending) -> Option<ResponseFrame>;
pub(crate) type ResponseTx = mpsc::Sender<Pending>;

// Deduct time spent waiting for tonic's HTTP/2 flow-control window. The
// receiver's monotonic clock does not share an epoch with the coordinator.
pub(crate) fn before_send(pending: Pending) -> Option<ResponseFrame> {
    let (mut message, deadline) = match pending {
        Ok(queued) => queued,
        Err(status) => return Some(Err(status)),
    };
    if let (Some(until), Some(Payload::Assign(batch))) = (deadline, &mut message.payload) {
        let left = until.saturating_duration_since(Instant::now()).as_millis();
        batch.ttl_ms = u32::try_from(left).unwrap_or_default().min(batch.ttl_ms);
        if batch.ttl_ms == 0 {
            return None;
        }
    }
    Some(Ok(message))
}

pub(crate) struct Join {
    pub node: Node,
    pub input: Streaming<protocol::Frame>,
    pub output: ResponseTx,
}

pub(crate) enum Incoming {
    Join(Box<Join>),
    Conflict,
    Incompatible(u32),
}

struct Admission(mpsc::Sender<Incoming>, Arc<Shared>);

impl Admission {
    fn accept(&self, first: protocol::Frame) -> Result<Node, Status> {
        if first.version != VERSION {
            let _ = self.0.try_send(Incoming::Incompatible(first.version));
            return Err(Status::failed_precondition("incompatible protocol version"));
        }
        let Ok(Payload::Hello(peer)) = wire::payload(first, "") else {
            return Err(Status::invalid_argument("expected hello"));
        };
        wire::node(peer).map_err(|_invalid| Status::invalid_argument("invalid node"))
    }

    fn admit(&self, arrival: Incoming) -> Result<(), Status> {
        self.0
            .try_send(arrival)
            .map_err(|_full| Status::resource_exhausted("admission queue full"))
    }
}

#[tonic::async_trait]
impl Cluster for Admission {
    type JoinStream = FilterMap<ReceiverStream<Pending>, Encode>;

    async fn join(
        &self,
        request: Request<Streaming<protocol::Frame>>,
    ) -> Result<Response<Self::JoinStream>, Status> {
        let mut input = request.into_inner();
        let first = timeout(CONNECT, input.message())
            .await
            .map_err(|_elapsed| Status::deadline_exceeded("hello timeout"))??
            .ok_or_else(|| Status::invalid_argument("missing hello"))?;
        let node = self.accept(first)?;
        let (output, responses) = mpsc::channel(8);
        self.admit(Incoming::Join(Box::new(Join {
            node,
            input,
            output,
        })))?;
        let encode: Encode = before_send;
        Ok(Response::new(
            ReceiverStream::new(responses).filter_map(encode),
        ))
    }

    async fn report(
        &self,
        request: Request<protocol::Split>,
    ) -> Result<Response<protocol::Ack>, Status> {
        let report = request.into_inner();
        if report.version != VERSION || !wire::valid_id(&report.reporter) {
            return Err(Status::invalid_argument("invalid conflict report"));
        }
        let permit = self
            .0
            .try_reserve()
            .map_err(|_full| Status::resource_exhausted("admission queue full"))?;
        self.1.signal(Signal::Detected);
        permit.send(Incoming::Conflict);
        Ok(Response::new(protocol::Ack {}))
    }
}

async fn connection(socket: TcpStream, service: ClusterServer<Admission>) {
    let adapter = TowerToHyperService::new(service);
    let _ = http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .keep_alive_interval(CONNECT)
        // Give the application heartbeat time to report its own timeout first.
        .keep_alive_timeout(DEAD.saturating_add(CONNECT))
        .max_concurrent_streams(1)
        .max_header_list_size(8192)
        .serve_connection(TokioIo::new(socket), adapter)
        .await;
}

// Serve the generated tonic service on bounded, owned HTTP/2 connections. A
// per-RPC limit alone would leave idle TCP sockets and handshakes unbounded.
pub(crate) async fn serve(
    lan: Lan,
    listener: TcpListener,
    incoming: mpsc::Sender<Incoming>,
    shared: Arc<Shared>,
) {
    let service = ClusterServer::new(Admission(incoming, shared))
        .max_decoding_message_size(MAX_FRAME)
        .max_encoding_message_size(MAX_FRAME);
    let mut active = JoinSet::new();
    loop {
        tokio::select! {
            _=active.join_next(), if !active.is_empty()=>(),
            accepted=listener.accept()=>{
                let Ok((socket,remote))=accepted else {return;};
                if active.len()>=MAX_PEERS*2 || !lan.contains(remote.ip()) || socket.set_nodelay(true).is_err() {continue;}
                let _=active.spawn(connection(socket,service.clone()));
            }
        }
    }
}

/// Cancel-safe: no established stream is shared with the caller until success.
pub(crate) async fn client(lan: Lan, remote: SocketAddr) -> Result<ClusterClient<Channel>> {
    ensure!(
        lan.contains(remote.ip()) && remote.port() != 0,
        "address outside selected LAN"
    );
    let channel = Endpoint::from_shared(format!("http://{remote}"))?
        .local_address(Some(lan.address.into()))
        .connect_timeout(CONNECT)
        .buffer_size(4)
        .connect()
        .await?;
    Ok(ClusterClient::new(channel)
        .max_decoding_message_size(MAX_FRAME)
        .max_encoding_message_size(MAX_FRAME))
}
