use engine::Job;
use model::{BatchKey, Node, WINDOW, Work};
use std::{
    collections::BTreeMap,
    mem,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub(super) struct Flight {
    pub key: BatchKey,
    pub until: Instant,
    pub units: f64,
}

impl Flight {
    pub(super) fn new(batch: &[Work], until: Instant) -> Option<Self> {
        let key = BatchKey::from(batch.first()?);
        let units = batch
            .iter()
            .map(|work| f64::from(work.attempts) * f64::from(work.challenge.kib))
            .sum();
        Some(Self { key, until, units })
    }
}

type Window = [Option<Flight>; WINDOW];
type Expired = (String, BatchKey);

// Only registered peers have windows. Remove a window with its last batch so
// disconnects and changes of session cannot leave owners or deadlines behind.
#[derive(Default)]
pub(crate) struct Flights {
    active: BTreeMap<String, Window>,
    collecting_since: Option<Instant>,
}

impl Flights {
    pub(crate) fn is_empty(&self) -> bool {
        self.active.is_empty()
    }

    pub(super) fn for_node(&self, node: &str) -> impl Iterator<Item = &Flight> {
        self.active.get(node).into_iter().flatten().flatten()
    }

    pub(super) fn queued(&self, node: &str) -> f64 {
        self.for_node(node).map(|flight| flight.units).sum()
    }

    pub(super) fn get(&self, node: &str, key: BatchKey) -> Option<Flight> {
        self.for_node(node)
            .find(|flight| flight.key == key)
            .copied()
    }

    pub(super) fn refresh(&self, node: &mut Node) {
        node.inflight = u32::try_from(self.for_node(&node.id).count()).unwrap_or_default();
        node.busy = node.inflight != 0;
    }

    pub(super) fn reserve(&mut self, node: &mut Node, flight: Flight) -> bool {
        let slots = if let Some(window) = self.active.get_mut(&node.id) {
            window
        } else {
            self.active.entry(node.id.clone()).or_default()
        };
        let Some(free) = slots.iter_mut().find(|slot| slot.is_none()) else {
            return false;
        };
        *free = Some(flight);
        self.refresh(node);
        true
    }

    pub(super) fn remove(&mut self, node: &str, key: BatchKey) -> Option<Flight> {
        let slots = self.active.get_mut(node)?;
        let flight = slots
            .iter_mut()
            .find(|slot| slot.is_some_and(|active| active.key == key))?
            .take();
        if slots.iter().all(Option::is_none) {
            let _ = self.active.remove(node);
        }
        flight
    }

    pub(super) fn expired(&self, now: Instant) -> Option<Expired> {
        self.active.iter().find_map(|(node, slots)| {
            slots
                .iter()
                .flatten()
                .find(|flight| flight.until <= now)
                .map(|flight| (node.clone(), flight.key))
        })
    }

    pub(super) fn disconnect(&mut self, node: &str, job: Option<&mut Job>) {
        if self.active.remove(node).is_some()
            && let Some(active) = job
        {
            active.revoke(node);
        }
    }

    pub(super) const fn stop_collecting(&mut self) {
        self.collecting_since = None;
    }

    // Only the reserve may wait briefly for a burst of outstanding price
    // replies. Never wait for a full batch at the end of a pass.
    pub(super) fn collecting(&mut self, now: Instant, available: usize, waiting: usize) -> bool {
        if available < waiting.saturating_mul(8) {
            let since = *self.collecting_since.get_or_insert(now);
            if now.saturating_duration_since(since) < Duration::from_millis(8) {
                return true;
            }
        }
        self.stop_collecting();
        false
    }

    pub(super) fn clear(&mut self, job: Option<&mut Job>) {
        self.stop_collecting();
        let windows = mem::take(&mut self.active);
        let Some(active) = job else { return };
        for (node, slots) in windows {
            for flight in slots.into_iter().flatten() {
                active.revoke_batch(&node, flight.key);
            }
        }
    }
}
