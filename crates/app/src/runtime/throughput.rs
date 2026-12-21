use crate::executor::Counters;
use model::Node;
use num_traits::ToPrimitive as _;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const PERIOD: Duration = Duration::from_secs(3);
const RESOLUTION: Duration = Duration::from_millis(200);

type Sample = (Instant, Counters);

pub(crate) struct Throughput(VecDeque<Sample>);

impl Throughput {
    pub(super) fn new(start: Instant) -> Self {
        let mut history = VecDeque::with_capacity(16);
        history.push_back((start, Counters::default()));
        Self(history)
    }

    // Only frame-rate samples enter history, even if commands trigger extra redraws.
    pub(super) fn sample(&mut self, node: &mut Node, total: Counters, now: Instant) {
        let history = &mut self.0;
        if history
            .back()
            .is_some_and(|(last, _)| now.saturating_duration_since(*last) < RESOLUTION)
        {
            return;
        }
        while history
            .get(1)
            .is_some_and(|(next, _)| now.saturating_duration_since(*next) >= PERIOD)
        {
            let _ = history.pop_front();
        }
        if let Some(&(start, base)) = history.front() {
            measure(node, total, base, now.saturating_duration_since(start));
        }
        history.push_back((now, total));
    }
}

fn measure(node: &mut Node, total: Counters, base: Counters, elapsed: Duration) {
    let rate = |count: u64| count.to_f64().unwrap_or_default() / elapsed.as_secs_f64();
    node.cpu_hps = rate(total.cpu.saturating_sub(base.cpu));
    node.gpu_hps = rate(total.gpu.saturating_sub(base.gpu));
    let active = total.active.saturating_sub(base.active);
    node.utilization = (active.as_secs_f64() / elapsed.as_secs_f64()).min(1.0);
    // Do not punish a fast device for time spent waiting on the coordinator.
    if active >= Duration::from_millis(20) {
        let units = total.units.saturating_sub(base.units);
        node.active_rate = units.to_f64().unwrap_or_default() / active.as_secs_f64();
    }
}

#[cfg(test)]
mod tests;
