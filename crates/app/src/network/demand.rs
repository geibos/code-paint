use super::LEASE;
use engine::Job;
use model::{Node, WINDOW};
use num_traits::ToPrimitive as _;

const TARGET_SECONDS: f64 = 0.25;
const CALIBRATION_KIB: f64 = 1_024.0;

// Wall-time CPU/GPU samples include idle time and can mix differently priced
// challenges. Both the live active rate and the fallback use KiB × attempts/s.
pub(crate) fn bandwidth(node: &Node) -> f64 {
    if node.active_rate.is_finite() && node.active_rate > 0.0 {
        node.active_rate
    } else {
        (node.profile.cpu_hps + node.profile.gpu_hps) * CALIBRATION_KIB
    }
}

pub(super) fn weight(node: &Node) -> f64 {
    bandwidth(node) / (1.0 + node.rtt_ms / 1_000.0 / TARGET_SECONDS)
}

// Allow for the request and return path, but leave at least a quarter of the
// lease for variance even when a round trip itself is expensive.
fn portion(latency: f64) -> f64 {
    latency.mul_add(4.0, TARGET_SECONDS)
}

fn horizon(latency: f64) -> f64 {
    (2.0 * portion(latency)).min((LEASE.as_secs_f64() - latency) * 0.75)
}

#[derive(Clone, Copy)]
pub(super) struct Load {
    committed: f64,
    expected: f64,
    fraction: f64,
}

impl Default for Load {
    fn default() -> Self {
        Self::new(0.0, 1.0, 0.0)
    }
}

impl Load {
    pub(super) fn new(committed: f64, fraction: f64, processed: f64) -> Self {
        Self {
            committed,
            expected: committed.mul_add(fraction, -processed).max(0.0),
            fraction,
        }
    }

    fn seconds(self, node: &Node) -> f64 {
        if self.expected == 0.0 {
            return 0.0;
        }
        (self.expected / bandwidth(node)).min(LEASE.as_secs_f64())
    }

    pub(super) fn millis(self, node: &Node) -> u32 {
        (self.seconds(node) * 1_000.0)
            .ceil()
            .to_u32()
            .unwrap_or_default()
    }

    // Request total depth, not a delta. Start with one portion and one reserve;
    // only ask for a deeper window when those portions actually turn out short.
    pub(super) fn depth(self, node: &Node, latency: f64) -> u32 {
        let limit = u32::try_from(WINDOW).unwrap_or_default();
        let seconds = self.seconds(node);
        let goal = horizon(latency);
        if node.inflight >= limit || seconds >= goal || seconds > portion(latency) {
            return 0;
        }
        if node.inflight == 0 {
            return limit.min(2);
        }
        let projected = (goal * f64::from(node.inflight) / seconds).ceil();
        projected.to_u32().unwrap_or(limit).min(limit)
    }

    // Only the soft target uses observed early completion. The hard deadline
    // allows for every assigned attempt and the entire return trip.
    pub(super) fn budget(self, node: &Node, job: &Job) -> Option<u64> {
        let latency = node.rtt_ms / 1_000.0;
        let rate = bandwidth(node);
        let remaining = (LEASE.as_secs_f64() - latency).mul_add(rate, -self.committed);
        let room = horizon(latency).mul_add(rate, -self.expected) / self.fraction;
        let target = portion(latency) * rate;
        if self.committed > 0.0 {
            let next = job.next_cost()?.to_f64()?;
            if self.expected > target || next > remaining.min(room) {
                return None;
            }
        }
        // An idle executor can always try one indivisible slice. The executor
        // still stops at the original deadline even if calibration was wrong.
        let units = target.min(room).min(remaining * 0.5);
        Some(units.to_u64().unwrap_or_default())
    }
}
