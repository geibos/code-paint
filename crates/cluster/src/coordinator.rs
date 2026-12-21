use crate::{
    Command, Engine, Event, HEARTBEAT, MAX_PEERS, Offer, Signal, Updates,
    protocol::{self, frame::Payload},
    transport::{Disconnect, Heartbeat, Incoming, Join, ResponseTx, enqueue},
    wire::{self, Lease},
};
use anyhow::{Result, ensure};
use model::{Node, Work};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{self, Instant, MissedTickBehavior},
};
use tokio_stream::{StreamExt as _, StreamMap, StreamNotifyClose};
use tonic::{Status, Streaming};
use uuid::Uuid;

#[cfg(test)]
mod tests;

const REPORT_TTL: Duration = Duration::from_secs(5);
type Input = StreamNotifyClose<Streaming<protocol::Frame>>;
type Message = Option<Result<protocol::Frame, Status>>;

struct Worker {
    session: Arc<str>,
    output: ResponseTx,
    heartbeat: Heartbeat,
    number: u64,
    active: Option<Lease>,
    cancel_pending: bool,
}

impl Worker {
    fn new(output: ResponseTx) -> Self {
        Self {
            session: Uuid::new_v4().to_string().into(),
            output,
            heartbeat: Heartbeat::default(),
            number: 0,
            active: None,
            cancel_pending: false,
        }
    }

    fn send(&self, payload: Payload) -> Result<bool> {
        enqueue(&self.output, || {
            Ok((wire::frame(&self.session, payload), None))
        })
    }

    fn cancel(&mut self) -> Result<()> {
        self.active = None;
        self.cancel_pending = !self.send(Payload::Cancel(true))?;
        Ok(())
    }

    fn tick(&mut self, local: &Node) -> Result<()> {
        if self.cancel_pending {
            self.cancel()?;
        }
        self.heartbeat.tick(&self.output, local, |payload| {
            Ok((wire::frame(&self.session, payload), None))
        })
    }

    fn busy(&self) -> bool {
        self.active
            .as_ref()
            .is_some_and(|lease| lease.deadline > Instant::now())
    }

    fn assign(&mut self, session: &str, work: Vec<Work>, deadline: Instant) -> Result<()> {
        ensure!(
            self.session.as_ref() == session && !self.busy() && !self.cancel_pending,
            "worker unavailable"
        );
        let remaining = deadline.saturating_duration_since(Instant::now());
        let number = self.number.saturating_add(1);
        let batch = wire::encode_assignment(number, &work, remaining)?;
        let frame = wire::frame(&self.session, Payload::Assign(batch));
        self.output.try_send(Ok((frame, Some(deadline))))?;
        self.number = number;
        self.active = Some(Lease {
            number,
            deadline,
            work,
        });
        Ok(())
    }

    fn complete(&mut self, identity: &str, batch: protocol::Results) -> Result<Option<Event>> {
        let Some(lease) = &self.active else {
            return Ok(None);
        };
        if batch.lease != lease.number || lease.deadline <= Instant::now() {
            return Ok(None);
        }
        let outcomes = wire::decode_results(batch)?;
        ensure!(lease.accepts(&outcomes), "result outside lease");
        self.active = None;
        Ok(Some(Event::Results {
            node: identity.into(),
            items: outcomes,
        }))
    }

    fn receive(&mut self, identity: &str, message: protocol::Frame) -> Result<Option<Event>> {
        match wire::payload(message, &self.session)? {
            Payload::Results(batch) => return self.complete(identity, batch),
            Payload::Stats(peer) => {
                let mut node = wire::node(peer)?;
                ensure!(node.id == identity, "worker ID changed");
                node.rtt_ms = self.heartbeat.rtt_ms();
                return Ok(Some(Event::Stats(node)));
            }
            Payload::Ping(token) => self.heartbeat.respond(&self.output, token, |payload| {
                Ok((wire::frame(&self.session, payload), None))
            })?,
            Payload::Pong(token) => self.heartbeat.pong(token)?,
            Payload::Assign(_) | Payload::Hello(_) | Payload::Cancel(_) => {
                anyhow::bail!("unexpected worker message")
            }
        }
        Ok(None)
    }
}

enum Broadcast {
    Heartbeat,
    Cancel,
}

#[derive(Default)]
struct Pool {
    workers: BTreeMap<String, Worker>,
    streams: StreamMap<String, Input>,
    direct: bool,
    reported: Option<Instant>,
    blocked: bool,
}

impl Pool {
    async fn join(&mut self, engine: &Engine, join: Join) {
        let identity = &join.node.id;
        let duplicate = *identity == engine.local.id || self.workers.contains_key(identity);
        if duplicate || self.workers.len() >= MAX_PEERS {
            let reason = Status::failed_precondition("duplicate node ID or full cluster");
            let _ = join.output.try_send(Err(reason));
            return;
        }
        let worker = Worker::new(join.output);
        let greeting = Payload::Hello(wire::peer(&engine.local));
        if !matches!(worker.send(greeting), Ok(true)) {
            return;
        }
        let _ = self
            .streams
            .insert(identity.clone(), StreamNotifyClose::new(join.input));
        engine.shared.connect(identity, Arc::clone(&worker.session));
        let _ = self.workers.insert(identity.clone(), worker);
        let _ = engine.events.send(Event::Online(join.node)).await;
    }

    async fn remove(&mut self, engine: &Engine, identity: String, reason: Disconnect) {
        engine.shared.disconnect(&identity);
        let _ = self.streams.remove(&identity);
        let _ = self.workers.remove(&identity);
        engine.offline(identity, reason).await;
    }

    async fn broadcast(&mut self, engine: &Engine, mode: Broadcast) {
        let mut failed = Vec::new();
        for (identity, worker) in &mut self.workers {
            let sent = match mode {
                Broadcast::Cancel => worker.cancel(),
                Broadcast::Heartbeat => worker.tick(&engine.local),
            };
            if let Err(error) = sent {
                failed.push((identity.clone(), error.into()));
            }
        }
        for (identity, reason) in failed {
            self.remove(engine, identity, reason).await;
        }
    }

    async fn dispatch(&mut self, engine: &Engine, offer: Offer) {
        let Some(first) = offer.batch.first() else {
            return;
        };
        let (generation, number) = (first.generation, first.id);
        let deadline = Instant::from_std(offer.until);
        if !self.blocked
            && !engine.shared.blocked.load(Ordering::Acquire)
            && let Some(worker) = self.workers.get_mut(&offer.node)
            && worker.assign(&offer.session, offer.batch, deadline).is_ok()
        {
            return;
        }
        let refused = Event::Declined {
            node: offer.node,
            generation,
            id: number,
        };
        let _ = engine.events.send(refused).await;
    }

    async fn command(&mut self, engine: &mut Engine, command: Command) {
        match command {
            Command::Stats(node) => engine.stats(node),
            Command::Cancel => self.broadcast(engine, Broadcast::Cancel).await,
            Command::Assign(offer) => self.dispatch(engine, offer).await,
            Command::Return(_) => (),
        }
    }

    async fn message(&mut self, engine: &Engine, identity: String, frame: Message) {
        let Some(worker) = self.workers.get_mut(&identity) else {
            return;
        };
        let received = match frame {
            Some(Ok(input)) => worker.receive(&identity, input),
            Some(Err(status)) => Err(status.into()),
            None => Err(Disconnect::Closed.into()),
        };
        match received {
            Ok(Some(event @ Event::Stats(_))) => {
                let _ = engine.events.try_send(event);
            }
            Ok(Some(event)) => {
                let _ = engine.events.send(event).await;
            }
            Ok(None) => (),
            Err(error) => self.remove(engine, identity, error.into()).await,
        }
    }

    async fn admit(&mut self, engine: &Engine, arrival: Incoming) {
        match arrival {
            Incoming::Join(join) => self.join(engine, *join).await,
            Incoming::Conflict => {
                engine.shared.signal(Signal::Admitted);
                self.reported = Some(Instant::now());
            }
            Incoming::Incompatible => {
                engine.notice("Rejected worker: incompatible protocol version");
            }
        }
    }

    fn observe(&mut self, engine: &Engine, count: usize) {
        self.direct = count != 0;
        if self.direct {
            engine.shared.signal(Signal::Admitted);
        }
    }

    async fn step(
        &mut self,
        engine: &mut Engine,
        updates: &mut Updates,
        sources: &mut Sources,
    ) -> bool {
        tokio::select! {
            Some(leaders)=updates.recv()=>self.observe(engine,leaders.len()),
            arrival=sources.incoming.recv()=>{
                let Some(request)=arrival else {engine.notice("LAN listener stopped");return false;};
                self.admit(engine,request).await;
            }
            Some((identity,input))=self.streams.next()=>self.message(engine,identity,input).await,
            Some(command)=engine.commands.recv()=>self.command(engine,command).await,
            _=sources.heartbeat.tick()=>self.broadcast(engine,Broadcast::Heartbeat).await,
        }
        true
    }

    async fn conflict(&mut self, engine: &Engine) {
        let blocked = self.direct
            || self
                .reported
                .is_some_and(|seen| seen.elapsed() < REPORT_TTL);
        if blocked != self.blocked {
            self.blocked = blocked;
            engine.shared.signal(Signal::Changed(blocked));
            let _ = engine.events.send(Event::Conflict(blocked)).await;
            if blocked {
                self.broadcast(engine, Broadcast::Cancel).await;
            }
        }
    }
}

struct Sources {
    incoming: mpsc::Receiver<Incoming>,
    heartbeat: time::Interval,
}

pub(crate) async fn run(
    mut engine: Engine,
    mut updates: Updates,
    incoming: mpsc::Receiver<Incoming>,
) {
    let mut pool = Pool::default();
    if let Ok(peers) = updates.try_recv() {
        pool.observe(&engine, peers.len());
    }
    let mut heartbeat = time::interval(HEARTBEAT);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut sources = Sources {
        incoming,
        heartbeat,
    };
    pool.conflict(&engine).await;
    while pool.step(&mut engine, &mut updates, &mut sources).await {
        pool.conflict(&engine).await;
    }
}
