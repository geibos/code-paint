use super::{LEASE, demand};
use engine::Job;
use model::{BatchKey, Node, Outcome, WINDOW, Work};
use num_traits::ToPrimitive as _;
use std::{
    collections::BTreeMap,
    mem,
    time::{Duration, Instant},
};

const RETRY: Duration = Duration::from_millis(750);

#[derive(Clone, Copy)]
pub(super) struct Flight {
    pub key: BatchKey,
    pub until: Instant,
    pub units: f64,
    pub attempts: f64,
}

impl Flight {
    pub(super) fn new(batch: &[Work], until: Instant) -> Option<Self> {
        let key = BatchKey::from(batch.first()?);
        let mut units = 0.0;
        let mut attempts = 0.0;
        for work in batch {
            let count = f64::from(work.attempts);
            units = count.mul_add(f64::from(work.challenge.kib), units);
            attempts += count;
        }
        Some(Self {
            key,
            until,
            units,
            attempts,
        })
    }
}

struct Credit {
    generation: u64,
    remaining: usize,
    received: Instant,
}

#[derive(Default)]
struct Window {
    active: Vec<Flight>,
    credit: Option<Credit>,
    fraction: Option<f64>,
}

impl Window {
    fn observe(&mut self, flight: Flight, answers: &[Outcome]) {
        let hashes: f64 = answers.iter().map(|answer| f64::from(answer.hashes)).sum();
        if hashes > 0.0 && hashes <= flight.attempts {
            let sample = hashes / flight.attempts;
            self.fraction = Some(self.fraction.unwrap_or(1.0).mul_add(0.75, sample * 0.25));
        }
    }
}

type Expired = (String, BatchKey);

// Only registered peers have windows. A spent grant or a duration sample is
// not a running lease: idle executors must not keep the fast timer ticking.
#[derive(Default)]
pub(crate) struct Flights {
    windows: BTreeMap<String, Window>,
    last_depth: u32,
    sent: Option<Instant>,
}

impl Flights {
    pub(crate) fn is_empty(&self) -> bool {
        self.windows.values().all(|window| window.active.is_empty())
    }

    pub(super) fn request_due(&self, depth: u32, active: u32, now: Instant) -> bool {
        if depth == 0 {
            return self.last_depth != 0;
        }
        active < depth
            && (depth != self.last_depth
                || self
                    .sent
                    .is_none_or(|sent| now.saturating_duration_since(sent) >= RETRY))
    }

    pub(super) const fn request_sent(&mut self, depth: u32, now: Instant) {
        self.last_depth = depth;
        self.sent = Some(now);
    }

    pub(super) const fn renew(&mut self) {
        self.sent = None;
    }

    // Translating an absolute request into a finite grant *at receipt* is
    // important: a completed flight must never restore already-spent credit.
    pub(super) fn request(&mut self, node: &str, slots: u32, generation: u64) {
        let depth = usize::try_from(slots).unwrap_or_default();
        if depth == 0 || depth > WINDOW {
            self.withdraw(node);
            return;
        }
        let window = if let Some(existing) = self.windows.get_mut(node) {
            existing
        } else {
            self.windows.entry(node.to_owned()).or_default()
        };
        window.credit = Some(Credit {
            generation,
            remaining: depth.saturating_sub(window.active.len()),
            received: Instant::now(),
        });
    }

    pub(super) fn withdraw(&mut self, node: &str) {
        if let Some(window) = self.windows.get_mut(node) {
            window.credit = None;
        }
    }

    pub(super) fn requested(&self, node: &str, slot: usize, generation: u64) -> bool {
        self.windows.get(node).is_some_and(|window| {
            window.active.len() == slot
                && window.credit.as_ref().is_some_and(|credit| {
                    credit.remaining > 0
                        && credit.generation == generation
                        && credit.received.elapsed() < LEASE
                })
        })
    }

    pub(super) fn for_node(&self, node: &str) -> impl Iterator<Item = &Flight> {
        self.windows
            .get(node)
            .into_iter()
            .flat_map(|window| &window.active)
    }

    pub(super) fn committed(&self, node: &str) -> f64 {
        self.for_node(node).map(|flight| flight.units).sum()
    }

    pub(super) fn reserve_ms(&self, node: &Node, processed: impl Fn(BatchKey) -> u64) -> u32 {
        let Some(window) = self.windows.get(&node.id) else {
            return 0;
        };
        let fraction = window.fraction.unwrap_or(1.0);
        let mut expected = 0.0;
        for flight in &window.active {
            let measured = processed(flight.key).to_f64().unwrap_or_default();
            // A long-running slice cannot pay down a queued sibling's estimate.
            expected += flight.units.mul_add(fraction, -measured).max(0.0);
        }
        demand::millis(node, expected)
    }

    pub(super) fn get(&self, node: &str, key: BatchKey) -> Option<Flight> {
        self.for_node(node)
            .find(|flight| flight.key == key)
            .copied()
    }

    pub(super) fn refresh(&self, node: &mut Node) {
        node.inflight = u32::try_from(self.for_node(&node.id).count()).unwrap_or_default();
        node.busy = node.inflight != 0;
        if !node.busy {
            node.reserve_ms = 0;
        }
    }

    pub(super) fn reserve(&mut self, node: &mut Node, flight: Flight) -> bool {
        let window = if let Some(existing) = self.windows.get_mut(&node.id) {
            existing
        } else {
            self.windows.entry(node.id.clone()).or_default()
        };
        if window.active.len() == WINDOW {
            return false;
        }
        if let Some(grant) = &mut window.credit {
            let Some(left) = grant.remaining.checked_sub(1) else {
                return false;
            };
            grant.remaining = left;
        }
        window.active.push(flight);
        self.refresh(node);
        true
    }

    pub(super) fn remove(&mut self, node: &str, key: BatchKey) -> Option<Flight> {
        let window = self.windows.get_mut(node)?;
        let position = window.active.iter().position(|active| active.key == key)?;
        Some(window.active.remove(position))
    }

    pub(super) fn complete(&mut self, node: &str, key: BatchKey, answers: &[Outcome]) -> bool {
        let Some(flight) = self.remove(node, key) else {
            return false;
        };
        if flight.until <= Instant::now() {
            return false;
        }
        if let Some(window) = self.windows.get_mut(node) {
            window.observe(flight, answers);
        }
        true
    }

    pub(super) fn expired(&self, now: Instant) -> Option<Expired> {
        self.windows.iter().find_map(|(node, window)| {
            window
                .active
                .iter()
                .find(|flight| flight.until <= now)
                .map(|flight| (node.clone(), flight.key))
        })
    }

    pub(super) fn disconnect(&mut self, node: &str, job: Option<&mut Job>) {
        if self
            .windows
            .remove(node)
            .is_some_and(|window| !window.active.is_empty())
            && let Some(active) = job
        {
            active.revoke(node);
        }
    }

    pub(super) fn clear(&mut self, job: Option<&mut Job>) {
        let windows = mem::take(self).windows;
        let Some(active) = job else { return };
        for (node, window) in windows {
            for flight in window.active {
                active.revoke_batch(&node, flight.key);
            }
        }
    }
}
