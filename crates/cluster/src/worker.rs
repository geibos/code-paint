use crate::{
    CONNECT, Command, Engine, Event, HEARTBEAT, Lan, Leader, MAX_PEERS, Signal, Updates, VERSION,
    protocol::{self, frame::Payload},
    transport::{self, Disconnect, Heartbeat},
    wire::{self, Lease},
};
use anyhow::{Context as _, Result, ensure};
use model::Node;
use std::{net::SocketAddr, sync::atomic::Ordering};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{self, Instant, MissedTickBehavior, timeout},
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::Streaming;
use uuid::Uuid;

struct Session {
    token: String,
    input: Streaming<protocol::Frame>,
    output: mpsc::Sender<protocol::Frame>,
    heartbeat: Heartbeat,
    last: u64,
    active: Option<Lease>,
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
            active: None,
        }
    }

    fn send(&self, payload: Payload) -> Result<()> {
        self.output
            .try_send(wire::frame(&self.token, payload))
            .context(Disconnect::Closed)?;
        Ok(())
    }

    fn assign(&mut self, batch: protocol::Assignment) -> Result<Event> {
        let number = batch.lease;
        ensure!(number > self.last, "stale lease");
        let (work, ttl) = wire::decode_assignment(batch)?;
        let deadline = Instant::now()
            .checked_add(ttl)
            .context("invalid deadline")?;
        self.last = number;
        self.active = Some(Lease {
            number,
            deadline,
            work: work.clone(),
        });
        Ok(Event::Assigned {
            items: work,
            until: deadline.into_std(),
        })
    }

    fn receive(&mut self, leader: &str, frame: protocol::Frame) -> Result<Option<Event>> {
        match wire::payload(frame, &self.token)? {
            Payload::Assign(batch) => return self.assign(batch).map(Some),
            Payload::Cancel(true) => return Ok(Some(self.cancel())),
            Payload::Stats(peer) => {
                let mut node = wire::node(peer)?;
                ensure!(node.id == leader, "coordinator ID changed");
                node.rtt_ms = self.heartbeat.rtt_ms();
                return Ok(Some(Event::Stats(node)));
            }
            Payload::Ping(token) => self.heartbeat.respond(&self.output, token, |payload| {
                wire::frame(&self.token, payload)
            })?,
            Payload::Pong(token) => self.heartbeat.pong(token)?,
            Payload::Results(_) | Payload::Hello(_) | Payload::Cancel(false) => {
                anyhow::bail!("unexpected coordinator message")
            }
        }
        Ok(None)
    }

    fn cancel(&mut self) -> Event {
        self.active = None;
        Event::Assigned {
            items: Vec::new(),
            until: Instant::now().into_std(),
        }
    }

    fn command(&mut self, engine: &mut Engine, command: Command) -> Result<()> {
        match command {
            Command::Stats(node) => engine.stats(node),
            Command::Return(outcomes) => {
                if let Some(lease) = &self.active
                    && lease.accepts(&outcomes)
                {
                    self.send(wire::encode_results(lease.number, outcomes))?;
                    self.active = None;
                }
            }
            Command::Cancel | Command::Assign(_) => (),
        }
        Ok(())
    }

    fn tick(&mut self, engine: &Engine) -> Result<()> {
        self.heartbeat.tick(&self.output, &engine.local, |payload| {
            wire::frame(&self.token, payload)
        })
    }

    async fn deliver(
        &mut self,
        engine: &Engine,
        leader: &str,
        frame: protocol::Frame,
    ) -> Result<()> {
        match self.receive(leader, frame)? {
            Some(stats @ Event::Stats(_)) => {
                let _ = engine.events.try_send(stats);
            }
            Some(_) if engine.shared.blocked.load(Ordering::Acquire) => self.active = None,
            Some(event) => engine.events.send(event).await?,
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
        let mut beat = time::interval(HEARTBEAT);
        beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let deadline = self.active.as_ref().map(|lease| lease.deadline);
            tokio::select! {
                Some(next)=search.updates.recv()=>{
                    search.leaders=next;
                    search.refresh(engine,Some(leader)).await;
                    if search.split { self.active=None; }
                },
                frame=self.input.next()=>self.deliver(engine,&leader.identity,frame.context(Disconnect::Closed)??).await?,
                command=next_command(&self.output,&mut engine.commands)=>self.command(engine,command?)?,
                ()=time::sleep_until(deadline.unwrap_or_else(Instant::now)),if deadline.is_some()=>engine.events.send(self.cancel()).await?,
                _=beat.tick()=>{self.tick(engine)?; search.warn(engine,Some(leader));},
            }
        }
    }
}

// Cancel-safe: wait for room before taking a result from the engine. This
// session is the only producer, so the slot stays free until select resumes.
async fn next_command(
    output: &mpsc::Sender<protocol::Frame>,
    commands: &mut mpsc::Receiver<Command>,
) -> Result<Command> {
    if output.capacity() == 0 {
        drop(output.reserve().await.context(Disconnect::Closed)?);
    }
    commands.recv().await.context("commands closed")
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
            let _ = engine.events.send(Event::Conflict(blocked)).await;
        }
        self.warn(engine, connected);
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
        let Some((mut session, remote)) = self.join(engine, &leader).await else {
            return;
        };
        self.join_failure = None;
        let _ = engine.events.send(Event::Online(remote)).await;
        let stopped = session.pump(engine, &leader, self).await;
        drop(session);
        if let Err(error) = stopped {
            engine.offline(leader.identity, error.into()).await;
        }
    }

    async fn changed(&mut self, engine: &mut Engine) -> bool {
        let retry = time::sleep(HEARTBEAT);
        tokio::pin!(retry);
        loop {
            tokio::select! {
                Some(next)=self.updates.recv()=>{
                    if self.leaders != next {
                        self.leaders=next;
                        return true;
                    }
                },
                command=engine.commands.recv()=>match command {
                    Some(Command::Stats(node))=>engine.stats(node),
                    Some(Command::Return(_) | Command::Cancel | Command::Assign(_))=>(),
                    None=>return false,
                },
                ()=&mut retry,if !self.leaders.is_empty()=>return true,
            }
        }
    }
}

pub(crate) async fn run(mut engine: Engine, lan: Lan, updates: Updates) {
    let mut search = Search::new(lan, updates);
    while search.changed(&mut engine).await {
        search.refresh(&engine, None).await;
        if let [leader] = search.leaders.as_slice()
            && leader.version == VERSION
        {
            search.attempt(&mut engine, leader.clone()).await;
            search.refresh(&engine, None).await;
        }
    }
}
