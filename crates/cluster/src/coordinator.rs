use crate::{
    Delivery, Engine, Event, Leader, MAX_PEERS, Offer, Shared, Signal, Updates,
    protocol::{self, frame::Payload},
    transport::{self, Disconnect, Heartbeat, Incoming, Join, ResponseTx, Tick, Timers, enqueue},
    wire::{self, Lease},
};
use anyhow::{Context as _, Result, ensure};
use model::{BatchKey, Node, WINDOW, Work};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::{StreamExt as _, StreamMap, StreamNotifyClose, once};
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
    active: Vec<Lease>,
    cancel_pending: bool,
}

impl Worker {
    fn new(output: ResponseTx) -> Self {
        Self {
            session: Uuid::new_v4().to_string().into(),
            output,
            heartbeat: Heartbeat::default(),
            number: 0,
            active: Vec::with_capacity(WINDOW),
            cancel_pending: false,
        }
    }

    fn send(&self, payload: Payload) -> Result<bool> {
        enqueue(&self.output, || {
            Ok((wire::frame(&self.session, payload), None))
        })
    }

    fn cancel(&mut self) {
        self.active.clear();
        // A full queue is retried on the next heartbeat. A closed output is
        // retired by the heartbeat or the input stream, just like a lost peer.
        self.cancel_pending = !matches!(self.send(Payload::Cancel(self.number)), Ok(true));
    }

    /// Cancel-safe: the pending flag survives until this output is ready or closed.
    async fn retry_cancel(&mut self) {
        if let Ok(slot) = self.output.reserve().await {
            let frame = wire::frame(&self.session, Payload::Cancel(self.number));
            slot.send(Ok((frame, None)));
        }
        self.cancel_pending = false;
    }

    fn tick(&mut self) -> Result<()> {
        if self.cancel_pending {
            self.cancel();
        }
        self.heartbeat.tick(&self.output, |payload| {
            Ok((wire::frame(&self.session, payload), None))
        })
    }

    fn stats(&self, local: &Node) -> Result<()> {
        transport::stats(&self.output, local, |payload| {
            Ok((wire::frame(&self.session, payload), None))
        })
    }

    // TTL starts slightly later on the remote clock. Retire an expired slot
    // explicitly before refilling it, even if its timer has not fired there yet.
    fn expire(&mut self) -> Result<()> {
        let now = Instant::now();
        while let Some(index) = self.active.iter().position(|lease| lease.deadline <= now) {
            let lease = self.active.get(index).context("missing lease")?;
            ensure!(
                self.send(Payload::Expire(lease.number))?,
                "worker congested"
            );
            let _ = self.active.swap_remove(index);
        }
        Ok(())
    }

    fn prepare(&mut self, session: &str, work: &[Work]) -> Result<()> {
        ensure!(
            self.session.as_ref() == session && !self.cancel_pending,
            "worker unavailable"
        );
        self.expire()?;
        ensure!(
            self.active.len() < WINDOW && !self.active.iter().any(|lease| lease.overlaps(work)),
            "full window or duplicate work"
        );
        Ok(())
    }

    fn assign(&mut self, session: &str, work: Vec<Work>, deadline: Instant) -> Result<()> {
        self.prepare(session, &work)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let number = self
            .number
            .checked_add(1)
            .context("lease number exhausted")?;
        let batch = wire::encode_assignment(number, &work, remaining)?;
        let frame = wire::frame(&self.session, Payload::Assign(batch));
        self.output.try_send(Ok((frame, Some(deadline))))?;
        self.number = number;
        self.active.push(Lease {
            number,
            deadline,
            work,
        });
        Ok(())
    }

    fn finish(&mut self, number: u64) -> Option<Lease> {
        let index = self
            .active
            .iter()
            .position(|lease| lease.number == number)?;
        let lease = self.active.swap_remove(index);
        (lease.deadline > Instant::now()).then_some(lease)
    }

    fn complete(&mut self, identity: &str, batch: protocol::Results) -> Option<Event> {
        let lease = self.finish(batch.lease)?;
        if let Ok(outcomes) = wire::decode_results(batch)
            && lease.accepts(&outcomes)
        {
            return Some(Event::Results {
                node: identity.into(),
                items: outcomes,
            });
        }
        // The frame is session-bound, but this batch is unusable. Requeue
        // just its original work rather than taking down a healthy sibling.
        Some(declined(identity.into(), lease.key()?))
    }

    fn decline(&mut self, identity: &str, number: u64) -> Option<Event> {
        let key = self.finish(number)?.key()?;
        Some(declined(identity.into(), key))
    }

    fn receive(&mut self, identity: &str, message: protocol::Frame) -> Result<Option<Event>> {
        match wire::payload(message, &self.session)? {
            Payload::Results(batch) => return Ok(self.complete(identity, batch)),
            Payload::Decline(number) => return Ok(self.decline(identity, number)),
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
            Payload::Assign(_) | Payload::Hello(_) | Payload::Cancel(_) | Payload::Expire(_) => {
                anyhow::bail!("unexpected worker message")
            }
        }
        Ok(None)
    }
}

const fn declined(node: String, key: BatchKey) -> Event {
    Event::Declined {
        node,
        generation: key.generation,
        id: key.first,
    }
}

#[derive(Default)]
struct Pool {
    workers: BTreeMap<String, Worker>,
    streams: StreamMap<String, Input>,
    direct: bool,
    reported: Option<Instant>,
    blocked: bool,
    epoch: u64,
}

impl Pool {
    /// Cancel-safe: no detached tasks. On interruption each unsent cancellation
    /// remains pending for the next heartbeat or blocked event delivery.
    async fn flush_cancels(&mut self) {
        let mut waiting = StreamMap::new();
        for (index, worker) in self.workers.values_mut().enumerate() {
            if worker.cancel_pending {
                let send = once(worker).then(Worker::retry_cancel);
                let _ = waiting.insert(index, Box::pin(send));
            }
        }
        while waiting.next().await.is_some() {}
    }

    // Reliable events apply backpressure but cannot stall a priority cancel.
    // Keep the original send future so a wakeup never loses its queue position.
    async fn emit(&mut self, engine: &mut Engine, event: impl Into<Delivery>) {
        let delivery = engine.events.send(event.into());
        tokio::pin!(delivery);
        let mut retry = true;
        loop {
            tokio::select! {
                biased;
                _=&mut delivery=>return,
                ()=engine.shared.cancelled.notified()=>{
                    self.synchronize(&engine.shared,&mut engine.local);
                    retry = true;
                },
                ()=self.flush_cancels(), if retry => retry = false,
            }
        }
    }

    async fn join(&mut self, engine: &mut Engine, join: Join) {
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
        let input = StreamNotifyClose::new(join.input);
        let _ = self.streams.insert(identity.clone(), input);
        let session = Arc::downgrade(&worker.session);
        let _ = self.workers.insert(identity.clone(), worker);
        self.emit(engine, Delivery::Online(join.node, session))
            .await;
    }

    async fn remove(&mut self, engine: &mut Engine, identity: String, reason: Disconnect) {
        let _ = self.streams.remove(&identity);
        let _ = self.workers.remove(&identity);
        for event in Engine::offline(identity, reason) {
            self.emit(engine, event).await;
        }
    }

    async fn broadcast(&mut self, engine: &mut Engine, mode: Tick) {
        let mut failed = Vec::new();
        for (identity, worker) in &mut self.workers {
            let sent = match mode {
                Tick::Heartbeat => worker.tick(),
                Tick::Stats => worker.stats(&engine.local),
            };
            if let Err(error) = sent {
                failed.push((identity.clone(), error.into()));
            }
        }
        for (identity, reason) in failed {
            self.remove(engine, identity, reason).await;
        }
    }

    fn cancel(&mut self, local: &mut Node) {
        local.job_active = false;
        for worker in self.workers.values_mut() {
            worker.cancel();
        }
    }

    fn synchronize(&mut self, shared: &Shared, local: &mut Node) {
        let epoch = shared.epoch.load(Ordering::Acquire);
        if self.epoch != epoch {
            self.epoch = epoch;
            self.cancel(local);
        }
    }

    async fn control(&mut self, engine: &mut Engine, control: Control) {
        self.synchronize(&engine.shared, &mut engine.local);
        match control {
            Control::Cancel => (),
            Control::Discovery(leaders) => self.observe(engine, &leaders),
            Control::Assign(offer) => self.dispatch(engine, offer).await,
        }
    }

    async fn dispatch(&mut self, engine: &mut Engine, offer: Offer) {
        let Some(key) = offer.batch.first().map(BatchKey::from) else {
            return;
        };
        let deadline = Instant::from_std(offer.until);
        if offer.epoch == self.epoch
            && !self.blocked
            && !engine.shared.blocked.load(Ordering::Acquire)
            && let Some(worker) = self.workers.get_mut(&offer.node)
            && let Some(session) = offer.session.upgrade()
            && worker.assign(&session, offer.batch, deadline).is_ok()
        {
            return;
        }
        self.emit(engine, declined(offer.node, key)).await;
    }

    async fn message(&mut self, engine: &mut Engine, identity: String, frame: Message) {
        self.synchronize(&engine.shared, &mut engine.local);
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
                engine.measurements(event);
            }
            Ok(Some(event)) => self.emit(engine, event).await,
            Ok(None) => (),
            Err(error) => self.remove(engine, identity, error.into()).await,
        }
    }

    async fn admit(&mut self, engine: &mut Engine, arrival: Option<Incoming>) -> bool {
        let Some(request) = arrival else {
            engine.notice("LAN listener stopped");
            return false;
        };
        match request {
            Incoming::Join(join) => self.join(engine, *join).await,
            Incoming::Conflict => {
                engine.shared.signal(Signal::Admitted);
                self.reported = Some(Instant::now());
            }
            Incoming::Incompatible(version) => engine.incompatible("worker", version),
        }
        true
    }

    fn observe(&mut self, engine: &Engine, leaders: &[Leader]) {
        engine.versions(leaders);
        self.direct = !leaders.is_empty();
        if self.direct {
            engine.shared.signal(Signal::Admitted);
        }
    }

    async fn tick(&mut self, engine: &mut Engine, tick: Tick) {
        if matches!(tick, Tick::Stats) {
            engine.refresh();
            if self.blocked {
                engine.local.job_active = false;
            }
        }
        self.broadcast(engine, tick).await;
    }

    async fn step(
        &mut self,
        engine: &mut Engine,
        updates: &mut Updates,
        sources: &mut Sources,
    ) -> bool {
        self.synchronize(&engine.shared, &mut engine.local);
        tokio::select! {
            arrival=sources.incoming.recv()=>return self.admit(engine,arrival).await,
            Some((identity,input))=self.streams.next()=>self.message(engine,identity,input).await,
            control=next_control(engine,updates,&mut sources.offers)=>self.control(engine,control).await,
            tick=sources.timers.next()=>self.tick(engine,tick).await,
        }
        true
    }

    async fn conflict(&mut self, engine: &mut Engine) {
        let blocked = self.direct
            || self
                .reported
                .is_some_and(|seen| seen.elapsed() < REPORT_TTL);
        if blocked != self.blocked {
            self.blocked = blocked;
            engine.shared.signal(Signal::Changed(blocked));
            if blocked {
                self.cancel(&mut engine.local);
            }
            self.emit(engine, Event::Conflict(blocked)).await;
        }
    }
}

enum Control {
    Cancel,
    Discovery(Vec<Leader>),
    Assign(Offer),
}

/// Cancel-safe: the epoch, not the wakeup, records the cancellation.
async fn next_control(
    engine: &Engine,
    updates: &mut Updates,
    offers: &mut mpsc::Receiver<Offer>,
) -> Control {
    tokio::select! {
        ()=engine.shared.cancelled.notified()=>Control::Cancel,
        Some(leaders)=updates.recv()=>Control::Discovery(leaders),
        Some(offer)=offers.recv()=>Control::Assign(offer),
    }
}

struct Sources {
    incoming: mpsc::Receiver<Incoming>,
    offers: mpsc::Receiver<Offer>,
    timers: Timers,
}

pub(crate) async fn run(
    mut engine: Engine,
    mut updates: Updates,
    incoming: mpsc::Receiver<Incoming>,
    offers: mpsc::Receiver<Offer>,
) {
    let mut pool = Pool::default();
    if let Ok(peers) = updates.try_recv() {
        pool.observe(&engine, &peers);
    }
    let mut sources = Sources {
        incoming,
        offers,
        timers: Timers::new(),
    };
    pool.conflict(&mut engine).await;
    while pool.step(&mut engine, &mut updates, &mut sources).await {
        pool.conflict(&mut engine).await;
    }
}
