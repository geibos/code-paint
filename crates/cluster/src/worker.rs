use crate::{
    CONNECT, Command, Engine, Event, HEARTBEAT, Lan, Leader, MAX_PEERS, Signal, Updates, VERSION,
    protocol::{self, frame::Payload},
    transport::{self, Heartbeat},
    wire::{self, Lease},
};
use anyhow::{Context as _, Result, ensure};
use model::Node;
use std::net::SocketAddr;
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
        self.output.try_send(wire::frame(&self.token, payload))?;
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
            Payload::Ping(token) => self.send(Payload::Pong(token))?,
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
        if let Some(ping) = self.heartbeat.tick()? {
            self.send(ping)?;
        }
        self.send(Payload::Stats(wire::peer(&engine.local)))
    }

    /// Cancel-safe on topology change: callers drop the entire session and emit Offline.
    async fn pump(&mut self, engine: &mut Engine, leader: &str) -> Result<()> {
        let mut beat = time::interval(HEARTBEAT);
        beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let deadline = self.active.as_ref().map(|lease| lease.deadline);
            tokio::select! {
                frame=self.input.next()=>match self.receive(leader,frame.context("stream closed")??)? {
                    Some(stats @ Event::Stats(_))=>{let _=engine.events.try_send(stats);}
                    Some(message)=>engine.events.send(message).await?,
                    None=>(),
                },
                command=engine.commands.recv()=>self.command(engine,command.context("commands closed")?)?,
                ()=time::sleep_until(deadline.unwrap_or_else(Instant::now)),if deadline.is_some()=>engine.events.send(self.cancel()).await?,
                _=beat.tick()=>self.tick(engine)?,
            }
        }
    }
}

/// Cancel-safe: the operation is a single idempotent notification with a short TTL.
async fn report(lan: Lan, addr: SocketAddr, split: protocol::Split) {
    if let Ok(mut client) = transport::client(lan, addr).await {
        let _ = client.report(split).await;
    }
}

fn warn_leaders(reports: &mut JoinSet<()>, lan: Lan, identity: &str, leaders: &[Leader]) {
    while reports.try_join_next().is_some() {}
    if !reports.is_empty() {
        return;
    }
    for leader in leaders.iter().take(MAX_PEERS) {
        let addr = leader.addr;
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
}

impl Search {
    fn new(lan: Lan, updates: Updates) -> Self {
        Self {
            lan,
            updates,
            leaders: Vec::new(),
            reports: JoinSet::new(),
            split: false,
        }
    }

    async fn attempt(&mut self, engine: &mut Engine) -> Option<Vec<Leader>> {
        let leader = self
            .leaders
            .first()
            .filter(|peer| peer.version == VERSION)?;
        let attempt = tokio::select! {
            biased;
            Some(next)=self.updates.recv()=>return Some(next),
            response=timeout(CONNECT,Session::join(self.lan,leader,&engine.local))=>response,
        };
        let Ok(Ok((session, remote))) = attempt else {
            engine.notice("LAN join failed; check coordinator, node ID and protocol version");
            return None;
        };
        let _ = engine.events.send(Event::Online(remote)).await;
        let change = connected(session, engine, &leader.identity, &mut self.updates).await;
        let offline = Event::Offline(leader.identity.clone());
        let _ = engine.events.send(offline).await;
        change
    }

    async fn update(&mut self, engine: &mut Engine) {
        loop {
            let blocked = self.leaders.len() > 1;
            if self.split != blocked {
                self.split = blocked;
                engine.shared.signal(Signal::Changed(blocked));
                let _ = engine.events.send(Event::Conflict(blocked)).await;
            }
            if blocked {
                warn_leaders(&mut self.reports, self.lan, &engine.local.id, &self.leaders);
                return;
            }
            let Some(next) = self.attempt(engine).await else {
                return;
            };
            self.leaders = next;
        }
    }
}

async fn connected(
    mut session: Session,
    engine: &mut Engine,
    leader: &str,
    updates: &mut Updates,
) -> Option<Vec<Leader>> {
    tokio::select! {
        biased;
        Some(next)=updates.recv()=>Some(next),
        _=session.pump(engine,leader)=>None,
    }
}

pub(crate) async fn run(mut engine: Engine, lan: Lan, updates: Updates) {
    let mut search = Search::new(lan, updates);
    let mut retry = time::interval(HEARTBEAT);
    retry.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            Some(next)=search.updates.recv()=>search.leaders=next,
            Some(command)=engine.commands.recv()=>{
                if let Command::Stats(node)=command {engine.stats(node);}
                continue;
            }
            _=retry.tick()=>(),
        }
        search.update(&mut engine).await;
    }
}
