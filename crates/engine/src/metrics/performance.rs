use model::{Challenge, Node, Performance, Phase, Snapshot};
use num_traits::ToPrimitive as _;
use std::{
    collections::{BTreeMap, VecDeque},
    mem,
    time::{Duration, Instant},
};

const HORIZON: Duration = Duration::from_secs(60);
const CALIBRATION_KIB: f64 = 1_024.0;

/// Active throughput in KiB × attempts/s, falling back to the calibrated profile.
/// Wall-time CPU/GPU rates include idle time and may mix different memory costs.
#[must_use]
pub fn bandwidth(node: &Node) -> f64 {
    if node.active_rate.is_finite() && node.active_rate > 0.0 {
        node.active_rate
    } else {
        (node.profile.cpu_hps + node.profile.gpu_hps) * CALIBRATION_KIB
    }
}

fn forecast(nodes: &[Node], work: Option<f64>) -> Option<f64> {
    let cost = work.filter(|cost| *cost > 0.0)?;
    let capacity: f64 = nodes
        .iter()
        .filter(|node| node.connected && node.capacity > 0)
        .map(bandwidth)
        .sum();
    let rate = capacity / cost;
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

#[derive(Clone, Copy)]
struct Frame {
    instant: Instant,
    generation: u64,
    confirmed: u64,
    on_board: usize,
}

impl Frame {
    const fn capture(view: &Snapshot, instant: Instant) -> Self {
        Self {
            instant,
            generation: view.generation,
            confirmed: view.http.publish.status.success,
            on_board: view.on_board,
        }
    }

    fn rates(self, start: Self, stats: &mut Performance) {
        let seconds = self
            .instant
            .saturating_duration_since(start.instant)
            .as_secs_f64();
        let receipts = self.confirmed.saturating_sub(start.confirmed);
        let change = self.on_board.abs_diff(start.on_board).to_f64();
        let elapsed = (seconds >= 1.0).then_some(seconds);
        stats.seconds = seconds;
        stats.confirmed_ps = receipts
            .to_f64()
            .zip(elapsed)
            .map(|(count, span)| count / span);
        stats.net_ps = change.zip(elapsed).map(|(pixels, span)| {
            if self.on_board < start.on_board {
                -pixels / span
            } else {
                pixels / span
            }
        });
    }
}

// Sum integer memory costs per difficulty. Subtracting floating-point work on
// expiry could erase cheap quotes still in the window after a very costly one.
#[derive(Default)]
struct Bin {
    count: u64,
    kib: u64,
}

type Prices = BTreeMap<u8, Bin>;
type Bucket = (Frame, Prices);

#[derive(Default)]
pub(super) struct Window {
    start: Option<Frame>,
    current: Prices,
    history: VecDeque<Bucket>,
    totals: Prices,
}

impl Window {
    pub(super) fn begin(&mut self, generation: u64, on_board: usize, confirmed: u64) {
        if self
            .start
            .is_some_and(|frame| frame.generation == generation)
        {
            return;
        }
        *self = Self::default();
        self.start = Some(Frame {
            instant: Instant::now(),
            generation,
            confirmed,
            on_board,
        });
    }

    pub(super) fn quote(&mut self, price: Challenge) {
        for bins in [&mut self.current, &mut self.totals] {
            let bin = bins.entry(price.bits).or_default();
            bin.count = bin.count.saturating_add(1);
            bin.kib = bin.kib.saturating_add(u64::from(price.kib));
        }
    }

    pub(super) fn refresh(&mut self, view: &mut Snapshot, now: Instant) {
        let running = view.phase == Phase::Running && view.synced;
        if !running
            || self
                .start
                .is_some_and(|old| old.generation != view.generation)
        {
            *self = Self::default();
            view.performance = Performance::default();
        }
        if !running {
            return;
        }
        let frame = Frame::capture(view, now);
        let start = self.advance(frame);
        frame.rates(start, &mut view.performance);
        self.estimate(&view.nodes, &mut view.performance);
    }

    // Close at most one interval per second. Each bucket's opening counters and
    // its quotes expire together, even when the coordinator skips frames.
    fn advance(&mut self, frame: Frame) -> Frame {
        let start = self.start.get_or_insert(frame);
        if frame.instant.saturating_duration_since(start.instant) >= Duration::from_secs(1) {
            self.history
                .push_back((*start, mem::take(&mut self.current)));
            *start = frame;
        }
        while let Some((old, _)) = self.history.front() {
            if frame.instant.saturating_duration_since(old.instant) <= HORIZON {
                return *old;
            }
            if let Some((_, expired)) = self.history.pop_front() {
                subtract(&mut self.totals, expired);
            }
        }
        *start
    }

    fn publish_prices(&self, stats: &mut Performance) {
        let mut count = 0.0;
        let mut hashes = 0.0;
        let mut work = 0.0;
        stats
            .prices
            .retain(|bits, _| self.totals.contains_key(bits));
        for (&bits, bin) in &self.totals {
            let _ = stats.prices.insert(bits, bin.count);
            let replies = bin.count.to_f64().unwrap_or_default();
            let attempts = 2.0_f64.powi(i32::from(bits));
            count += replies;
            hashes = attempts.mul_add(replies, hashes);
            work = attempts.mul_add(bin.kib.to_f64().unwrap_or_default(), work);
        }
        stats.mean_hashes = (count > 0.0).then(|| hashes / count);
        stats.mean_kib_hashes = (count > 0.0).then(|| work / count);
    }

    fn estimate(&self, nodes: &[Node], stats: &mut Performance) {
        self.publish_prices(stats);
        stats.expected_ps = forecast(nodes, stats.mean_kib_hashes);
        stats.efficiency = stats
            .net_ps
            .zip(stats.expected_ps)
            .map(|(net, rate)| net / rate);
    }
}

fn subtract(totals: &mut Prices, expired: Prices) {
    for (bits, old) in expired {
        if let Some(bin) = totals.get_mut(&bits) {
            bin.count = bin.count.saturating_sub(old.count);
            bin.kib = bin.kib.saturating_sub(old.kib);
            if bin.count == 0 {
                let _ = totals.remove(&bits);
            }
        }
    }
}
