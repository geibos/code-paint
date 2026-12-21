use crate::{
    Event,
    protocol::{Frame, frame::Payload},
    transport::Disconnect,
    wire::{self, Lease},
};
use anyhow::{Context as _, Result, ensure};
use model::{BatchKey, Outcome, WINDOW};
use std::{
    future::pending,
    sync::{Mutex, MutexGuard},
};
use tokio::{
    sync::{Notify, mpsc},
    time::{Instant, sleep_until},
};

enum Reply {
    Results(Vec<Outcome>),
    Decline,
}

struct Slot {
    lease: Lease,
    reply: Option<Reply>,
}

type Slots = Vec<Slot>;
type Deadline = (Instant, u64);

// The lease itself owns the reply slot. A full output queue never evicts a
// result, and a session reset drops even replies not yet picked up by tonic.
#[derive(Default)]
pub(crate) struct Replies {
    slots: Mutex<Slots>,
    ready: Notify,
}

impl Replies {
    fn slots(&self) -> Result<MutexGuard<'_, Slots>> {
        self.slots
            .lock()
            .map_err(|_poisoned| Disconnect::Closed.into())
    }

    pub(super) fn register(&self, lease: Lease) -> Result<()> {
        let mut slots = self.slots()?;
        ensure!(
            slots.len() < WINDOW && !slots.iter().any(|slot| slot.lease.overlaps(&lease.work)),
            "full window or duplicate work"
        );
        slots.push(Slot { lease, reply: None });
        drop(slots);
        Ok(())
    }

    pub(crate) fn complete(&self, answers: Vec<Outcome>) -> bool {
        let Some(key) = answers.first().map(BatchKey::from) else {
            return false;
        };
        self.submit(key, Some(answers))
    }

    pub(crate) fn submit(&self, key: BatchKey, answers: Option<Vec<Outcome>>) -> bool {
        let Ok(mut slots) = self.slots() else {
            return false;
        };
        let Some(index) = slots.iter().position(|slot| {
            slot.reply.is_none()
                && slot.lease.key() == Some(key)
                && slot.lease.deadline > Instant::now()
                && answers
                    .as_ref()
                    .is_none_or(|batch| slot.lease.accepts(batch))
        }) else {
            return false;
        };
        // Keep completion order, which need not be assignment order.
        let mut slot = slots.remove(index);
        slot.reply = Some(answers.map_or(Reply::Decline, Reply::Results));
        slots.push(slot);
        drop(slots);
        self.ready.notify_one();
        true
    }

    pub(super) fn clear(&self) -> Result<()> {
        self.slots()?.clear();
        Ok(())
    }

    pub(super) fn earliest(&self) -> Result<Option<Deadline>> {
        Ok(self
            .slots()?
            .iter()
            .map(|slot| (slot.lease.deadline, slot.lease.number))
            .min())
    }

    pub(super) fn expire(&self, number: u64) -> Result<Option<Event>> {
        let mut slots = self.slots()?;
        let Some(index) = slots.iter().position(|slot| slot.lease.number == number) else {
            return Ok(None);
        };
        let key = slots.remove(index).lease.key().context("empty lease")?;
        drop(slots);
        Ok(Some(Event::Expired(key)))
    }

    /// Cancel-safe: removal happens after the timer, with no further wait.
    pub(super) async fn expired(&self) -> Result<Event> {
        let Some((deadline, number)) = self.earliest()? else {
            return pending().await;
        };
        sleep_until(deadline).await;
        self.expire(number)?.context("missing expired lease")
    }

    fn ready_index(slots: &[Slot]) -> Option<usize> {
        slots
            .iter()
            .position(|slot| slot.reply.is_some() && slot.lease.deadline > Instant::now())
    }

    fn take_ready(&self) -> Result<Option<Slot>> {
        let mut slots = self.slots()?;
        Ok(Self::ready_index(&slots).map(|index| slots.remove(index)))
    }

    /// Cancel-safe: a reply leaves the window only after reserving output space;
    /// no suspension point between removing the slot and handing it to tonic.
    pub(super) async fn send_ready(&self, output: &mpsc::Sender<Frame>, token: &str) -> Result<()> {
        while Self::ready_index(&self.slots()?).is_none() {
            self.ready.notified().await;
        }
        let permit = output.reserve().await.context(Disconnect::Closed)?;
        let Some(slot) = self.take_ready()? else {
            return Ok(());
        };
        let number = slot.lease.number;
        let payload = match slot.reply.context("missing lease response")? {
            Reply::Results(answers) => wire::encode_results(number, answers),
            Reply::Decline => Payload::Decline(number),
        };
        permit.send(wire::frame(token, payload));
        Ok(())
    }
}
