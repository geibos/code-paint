use crate::{
    CONNECT, DEAD, Delivery, Engine, Event, HEARTBEAT, Lan, Leader, MAX_PEERS, QueuedEvent, Signal,
    Updates, VERSION,
    protocol::{self, frame::Payload},
    transport::{self, Disconnect, Heartbeat, Tick, Timers},
    wire::{self, Lease},
};
use anyhow::{Context as _, Result, ensure};
use model::Node;
use std::{
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{self, Instant, timeout},
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::Streaming;
use uuid::Uuid;

mod replies;
#[cfg(test)]
mod tests;
pub(crate) use replies::Replies;

struct Session {
    token: String,
    input: Streaming<protocol::Frame>,
    output: mpsc::Sender<protocol::Frame>,
    heartbeat: Heartbeat,
    last: u64,
    cancelled_through: u64,
    replies: Arc<Replies>,
}

type Greeting = (String, Node);

fn validate(hello: protocol::Frame, leader: &Leader, local: &Node) -> Result<Greeting> {
    let token = Uuid::parse_str(&hello.session)?.to_string();
    let Payload::Hello(peer) = wire::payload(hello, &token)? else {
        anyhow::bail!("expected coordinator hello");
    };
    let remote = wire::node(peer)?;
    ensure!(remote.id == leader.identity, "unexpected coordinator ID");
    ensure!(remote.id != local.id, "refusing self-connection");
    Ok((token, remote))
}

impl Session {
    /// Cancel-safe: dropping the handshake closes both stream halves.
    async fn join(lan: Lan, leader: &Leader, local: &Node) -> Result<(Self, Node)> {
        let mut client = transport::client(lan, leader.addr).await?;
        let (output, requests) = mpsc::channel(8);
        output.try_send(wire::hello(local))?;
        let mut input = client
            .join(ReceiverStream::new(requests))
            .await?
            .into_inner();
        let hello = input
            .message()
            .await?
            .context("missing coordinator hello")?;
        let (token, remote) = validate(hello, leader, local)?;
        Ok((Self::new(token, input, output), remote))
    }

    fn new(
        token: String,
        input: Streaming<protocol::Frame>,
        output: mpsc::Sender<protocol::Frame>,
    ) -> Self {
        Self {
            token,
            input,
            output,
            heartbeat: Heartbeat::default(),
            last: 0,
            cancelled_through: 0,
            replies: Arc::default(),
        }
    }

    fn assign(&mut self, batch: protocol::Assignment) -> Result<Event> {
        let number = batch.lease;
        ensure!(number > self.last, "stale lease");
        let (work, ttl) = wire::decode_assignment(batch)?;
        let deadline = Instant::now()
            .checked_add(ttl)
            .context("invalid deadline")?;
        self.last = number;
        self.replies.register(Lease {
            number,
            deadline,
            work: work.clone(),
        })?;
        Ok(Event::Assigned {
            items: work,
            until: deadline.into_std(),
        })
    }

    fn cancel(&mut self, through: u64) -> Option<Event> {
        if through < self.last || through <= self.cancelled_through {
            return None;
        }
        self.last = through;
        self.cancelled_through = through;
        Some(Event::Assigned {
            items: Vec::new(),
            until: Instant::now().into_std(),
        })
    }

    fn stats(&self, leader: &str, peer: protocol::Peer) -> Result<Event> {
        let mut node = wire::node(peer)?;
        ensure!(node.id == leader, "coordinator ID changed");
        node.job_active |= self.replies.earliest()?.is_some();
        node.rtt_ms = self.heartbeat.rtt_ms();
        Ok(Event::Stats(node))
    }

    fn receive(&mut self, leader: &str, frame: protocol::Frame) -> Result<Option<Event>> {
        match wire::payload(frame, &self.token)? {
            Payload::Assign(batch) => return self.assign(batch).map(Some),
            Payload::Expire(number) => return self.replies.expire(number),
            Payload::Cancel(through) => return Ok(self.cancel(through)),
            Payload::Stats(peer) => return self.stats(leader, peer).map(Some),
            Payload::Ping(token) => self.heartbeat.respond(&self.output, token, |payload| {
                wire::frame(&self.token, payload)
            })?,
            Payload::Pong(token) => return Ok(Some(Event::Heartbeat(self.heartbeat.pong(token)?))),
            Payload::Results(_) | Payload::Hello(_) | Payload::Decline(_) | Payload::Pull(_) => {
                anyhow::bail!("unexpected coordinator message")
            }
        }
        Ok(None)
    }

    fn tick(&mut self, tick: Tick, engine: &mut Engine, warn: impl FnOnce(&Engine)) -> Result<()> {
        let encode = |payload| wire::frame(&self.token, payload);
        match tick {
            Tick::Heartbeat => {
                warn(engine);
                self.heartbeat.tick(&self.output, encode)
            }
            Tick::Stats => {
                engine.refresh();
                transport::stats(&self.output, &engine.local, encode)
            }
        }
    }

    // The engine can only submit replies and pulls to a session it has observed.
    // Dropping or replacing this outbox invalidates even queued event handles.
    fn ready(&self, event: Event) -> QueuedEvent {
        QueuedEvent::new(Delivery::Worker(event, Arc::downgrade(&self.replies)))
    }

    async fn deliver(
        &mut self,
        engine: &Engine,
        leader: &str,
        frame: protocol::Frame,
    ) -> Result<()> {
        match self.receive(leader, frame)? {
            Some(event @ (Event::Stats(_) | Event::Heartbeat(_))) => engine.measurements(event),
            Some(_) if engine.shared.blocked.load(Ordering::Acquire) => self.replies.clear()?,
            Some(event) if matches!(&event, Event::Assigned { items: batch, .. } if batch.is_empty()) =>
            {
                self.replies = Arc::default();
                engine.events.send(self.ready(event)).await?;
                timeout(DEAD, fence(engine))
                    .await
                    .context(Disconnect::Timeout)??;
            }
            Some(event) => engine.events.send(event.into()).await?,
            None => (),
        }
        Ok(())
    }

    async fn pump(
        &mut self,
        engine: &mut Engine,
        leader: &Leader,
        search: &mut Search,
    ) -> Result<()> {
        let mut timers = Timers::new();
        loop {
            let replies = &self.replies;
            tokio::select! {
                Some(next)=search.updates.recv()=>{
                    search.update(engine, leader, next).await;
                    if search.split {
                        replies.clear()?;
                    }
                }
                frame=self.input.next()=>self.deliver(engine,&leader.identity,frame.context(Disconnect::Closed)??).await?,
                sent=replies.send_ready(&self.output,&self.token,self.cancelled_through)=>sent?,
                expired=replies.expired()=>engine.events.send(expired?.into()).await?,
                tick=timers.next()=>self.tick(tick,engine,|active|search.warn(active,Some(leader)))?,
            }
        }
    }
}

/// Cancel-safe: only reserves capacity. FIFO permits fence earlier events,
/// including cancellation, before any batch key can be reused by a new job.
async fn fence(engine: &Engine) -> Result<()> {
    drop(
        engine
            .events
            .reserve_many(engine.events.max_capacity())
            .await?,
    );
    Ok(())
}

/// Cancel-safe: the operation is a single idempotent notification with a short TTL.
async fn report(lan: Lan, addr: SocketAddr, split: protocol::Split) {
    if let Ok(mut client) = transport::client(lan, addr).await {
        let _ = client.report(split).await;
    }
}

fn warn_leaders(
    reports: &mut JoinSet<()>,
    lan: Lan,
    identity: &str,
    targets: impl Iterator<Item = SocketAddr>,
) {
    while reports.try_join_next().is_some() {}
    if !reports.is_empty() {
        return;
    }
    for addr in targets.take(MAX_PEERS) {
        let split = protocol::Split {
            version: VERSION,
            reporter: identity.into(),
        };
        let _ = reports.spawn(async move {
            let _ = timeout(CONNECT, report(lan, addr, split)).await;
        });
    }
}

struct Search {
    lan: Lan,
    updates: Updates,
    leaders: Vec<Leader>,
    reports: JoinSet<()>,
    split: bool,
    join_failure: Option<&'static str>,
}

impl Search {
    fn new(lan: Lan, updates: Updates) -> Self {
        Self {
            lan,
            updates,
            leaders: Vec::new(),
            reports: JoinSet::new(),
            split: false,
            join_failure: None,
        }
    }

    fn warn(&mut self, engine: &Engine, connected: Option<&Leader>) {
        if !self.split {
            return;
        }
        let targets = connected.into_iter().map(|peer| peer.addr).chain(
            self.leaders
                .iter()
                .filter(|peer| connected.is_none_or(|live| live.identity != peer.identity))
                .map(|peer| peer.addr),
        );
        warn_leaders(&mut self.reports, self.lan, &engine.local.id, targets);
    }

    // A working stream is evidence of a coordinator even when multicast is lost.
    // Keep heartbeats running during a split, but accept no work until it clears.
    async fn refresh(&mut self, engine: &Engine, connected: Option<&Leader>) {
        let blocked = connected.map_or_else(
            || self.leaders.len() > 1,
            |live| {
                self.leaders
                    .iter()
                    .any(|peer| peer.identity != live.identity)
            },
        );
        if self.split != blocked {
            self.split = blocked;
            engine.shared.signal(Signal::Changed(blocked));
            let _ = engine.events.send(Event::Conflict(blocked).into()).await;
        }
        self.warn(engine, connected);
    }

    async fn update(&mut self, engine: &Engine, leader: &Leader, next: Vec<Leader>) {
        engine.versions(&next);
        self.leaders = next;
        self.refresh(engine, Some(leader)).await;
    }

    fn failed(&mut self, engine: &Engine, reason: &'static str) {
        if self.join_failure.replace(reason) != Some(reason) {
            engine.notice(reason);
        }
    }

    async fn join(&mut self, engine: &Engine, leader: &Leader) -> Option<(Session, Node)> {
        let attempt = timeout(CONNECT, Session::join(self.lan, leader, &engine.local));
        tokio::pin!(attempt);
        let failure = loop {
            tokio::select! {
                Some(next)=self.updates.recv()=>{
                    engine.versions(&next);
                    self.leaders=next;
                    if self.leaders.iter().any(|peer| peer != leader) { return None; }
                },
                response=&mut attempt=>match response {
                    Ok(Ok(joined))=>return Some(joined),
                    Ok(Err(_))=>break "LAN join failed; check coordinator, node ID and protocol version",
                    Err(_)=>break "LAN join timed out; check Wi-Fi and coordinator firewall",
                }
            }
        };
        self.failed(engine, failure);
        None
    }

    async fn attempt(&mut self, engine: &mut Engine, leader: Leader) {
        engine.refresh();
        let Some((mut session, remote)) = self.join(engine, &leader).await else {
            return;
        };
        self.join_failure = None;
        let _ = engine
            .events
            .send(session.ready(Event::Online(remote)))
            .await;
        let stopped = session.pump(engine, &leader, self).await;
        drop(session);
        if let Err(error) = stopped {
            for event in Engine::offline(leader.identity, error.into()) {
                let _ = engine.events.send(event.into()).await;
            }
            // Batch keys are unique only within a session. Do not expose slots
            // for another session until the engine has received Offline.
            let _ = fence(engine).await;
        }
    }

    async fn changed(&mut self, engine: &Engine) -> bool {
        let retry = time::sleep(HEARTBEAT);
        tokio::pin!(retry);
        loop {
            tokio::select! {
                Some(next)=self.updates.recv()=>{
                    if self.leaders != next {
                        engine.versions(&next);
                        self.leaders=next;
                        return true;
                    }
                },
                ()=&mut retry,if !self.leaders.is_empty()=>return true,
                ()=engine.events.closed()=>return false,
            }
        }
    }
}

pub(crate) async fn run(mut engine: Engine, lan: Lan, updates: Updates) {
    let mut search = Search::new(lan, updates);
    while search.changed(&engine).await {
        search.refresh(&engine, None).await;
        if let [leader] = search.leaders.as_slice()
            && leader.version == VERSION
        {
            search.attempt(&mut engine, leader.clone()).await;
            search.refresh(&engine, None).await;
        }
    }
}
