use super::PRICE_WINDOW;
use crate::network::bandwidth;
use model::{Challenge, Snapshot};
use num_traits::ToPrimitive;

const HORIZON_SECONDS: f64 = 2.0;
pub(super) const MAX_READY: usize = 4096;

#[derive(Default)]
pub(super) struct Supply {
    // Expected KiB × attempts per point, including the surcharge in recent quotes.
    cost: Option<f64>,
    measured: bool,
}

impl Supply {
    pub(super) fn quoted(&mut self, quote: Challenge) {
        let sample = expected_cost(quote.bits, quote.kib);
        self.cost = Some(
            self.cost
                .map_or(sample, |old| old.mul_add(0.9375, sample / 16.0)),
        );
    }

    pub(super) fn observe(&mut self, history: &[u64]) {
        // The panel retains only a minute of buckets; an established API limit
        // must survive the last positive bucket rolling off the left edge.
        self.measured = self.measured || settled(history).is_some();
    }

    fn compute_rate(&self, view: &Snapshot) -> f64 {
        let rate: f64 = view
            .nodes
            .iter()
            .filter(|node| node.connected && node.capacity > 0)
            .map(bandwidth)
            .sum();
        let cost = self
            .cost
            .unwrap_or_else(|| expected_cost(view.bits, view.kib));
        if rate > 0.0 && cost > 0.0 {
            rate / cost
        } else {
            // Bootstrap one round of GETs before calibration or the first usable quote.
            PRICE_WINDOW.to_f64().unwrap_or_default() / HORIZON_SECONDS
        }
    }

    pub(super) fn target(&self, view: &Snapshot) -> usize {
        let compute = self.compute_rate(view);
        let throughput = self
            .acceptance(&view.accepted_history)
            .map_or(compute, |api| api.min(compute));
        (throughput * HORIZON_SECONDS)
            .ceil()
            .to_usize()
            .unwrap_or(MAX_READY)
            .clamp(1, MAX_READY)
    }

    // Metrics publishes one bucket per second. Ignore startup before the first
    // receipt; after a stall the first new receipt must not reset the window.
    fn acceptance(&self, history: &[u64]) -> Option<f64> {
        let first = settled(history).or_else(|| self.measured.then_some(0))?;
        let start = first.max(history.len().saturating_sub(5));
        let recent = history.get(start..)?;
        if recent.is_empty() {
            return None;
        }
        let total: f64 = recent.iter().filter_map(ToPrimitive::to_f64).sum();
        Some(total / recent.len().to_f64()?)
    }
}

fn settled(history: &[u64]) -> Option<usize> {
    let first = history.iter().position(|&count| count != 0)?;
    (history.len().saturating_sub(first) >= 3).then_some(first)
}

fn expected_cost(bits: u8, kib: u32) -> f64 {
    f64::from(kib) * 2.0_f64.powi(i32::from(bits))
}
