use crate::{
    Event,
    protocol::{Frame, Pull, frame::Payload},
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

#[derive(Default)]
struct Pending {
    slots: Vec<Slot>,
    pull: Option<u32>,
}

type Deadline = (Instant, u64);

// The lease itself owns the reply slot. A full output queue never evicts a
// result, and a session reset drops even replies not yet picked up by tonic.
#[derive(Default)]
pub(crate) struct Replies {
    pending: Mutex<Pending>,
    ready: Notify,
}

impl Replies {
    fn pending(&self) -> Result<MutexGuard<'_, Pending>> {
        self.pending
            .lock()
            .map_err(|_poisoned| Disconnect::Closed.into())
    }

    pub(crate) fn pull(&self, slots: u32) -> bool {
        let Ok(mut pending) = self.pending() else {
            return false;
        };
        pending.pull = Some(slots);
        drop(pending);
        self.ready.notify_one();
        true
    }

    pub(super) fn register(&self, lease: Lease) -> Result<()> {
        let mut pending = self.pending()?;
        let slots = &mut pending.slots;
        ensure!(
            slots.len() < WINDOW && !slots.iter().any(|slot| slot.lease.overlaps(&lease.work)),
            "full window or duplicate work"
        );
        slots.push(Slot { lease, reply: None });
        drop(pending);
        Ok(())
    }

    pub(crate) fn complete(&self, answers: Vec<Outcome>) -> bool {
        let Some(key) = answers.first().map(BatchKey::from) else {
            return false;
        };
        self.submit(key, Some(answers))
    }

    pub(crate) fn submit(&self, key: BatchKey, answers: Option<Vec<Outcome>>) -> bool {
        let Ok(mut pending) = self.pending() else {
            return false;
        };
        let slots = &mut pending.slots;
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
        drop(pending);
        self.ready.notify_one();
        true
    }

    pub(super) fn clear(&self) -> Result<()> {
        let mut pending = self.pending()?;
        pending.slots.clear();
        pending.pull = None;
        drop(pending);
        Ok(())
    }

    pub(super) fn earliest(&self) -> Result<Option<Deadline>> {
        Ok(self
            .pending()?
            .slots
            .iter()
            .map(|slot| (slot.lease.deadline, slot.lease.number))
            .min())
    }

    pub(super) fn expire(&self, number: u64) -> Result<Option<Event>> {
        let mut pending = self.pending()?;
        let slots = &mut pending.slots;
        let Some(index) = slots.iter().position(|slot| slot.lease.number == number) else {
            return Ok(None);
        };
        let key = slots.remove(index).lease.key().context("empty lease")?;
        drop(pending);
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

    fn has_ready(&self) -> Result<bool> {
        let pending = self.pending()?;
        Ok(pending.pull.is_some() || Self::ready_index(&pending.slots).is_some())
    }

    // Retire completed leases before asking the coordinator to refill them.
    // A pull owns its own replaceable slot, even when every lease has a reply.
    fn take_ready(&self, after_cancel: u64) -> Result<Option<Payload>> {
        let mut pending = self.pending()?;
        let Some(index) = Self::ready_index(&pending.slots) else {
            return Ok(pending.pull.take().map(|slots| {
                Payload::Pull(Pull {
                    slots,
                    after_cancel,
                })
            }));
        };
        let slot = pending.slots.remove(index);
        drop(pending);
        let number = slot.lease.number;
        Ok(Some(
            match slot.reply.context("missing lease response")? {
                Reply::Results(answers) => wire::encode_results(number, answers),
                Reply::Decline => Payload::Decline(number),
            },
        ))
    }

    /// Cancel-safe: notification only wakes this consumer. Nothing leaves the
    /// outbox until a permit is reserved, then enqueueing is synchronous.
    pub(super) async fn send_ready(
        &self,
        output: &mpsc::Sender<Frame>,
        token: &str,
        after_cancel: u64,
    ) -> Result<()> {
        while !self.has_ready()? {
            self.ready.notified().await;
        }
        let permit = output.reserve().await.context(Disconnect::Closed)?;
        if let Some(payload) = self.take_ready(after_cancel)? {
            permit.send(wire::frame(token, payload));
        }
        Ok(())
    }
}
