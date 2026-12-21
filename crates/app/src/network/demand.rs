use super::LEASE;
use engine::Job;
use model::Node;
use num_traits::ToPrimitive as _;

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

// A serial executor needs time for all queued attempts and the return trip.
// Spend at most half the remainder per take to allow for rate fluctuations.
// Job permits one indivisible slice over that estimate: an idle worker can
// always try one, but a queued slice must fit the remaining lease.
pub(super) fn budget(node: &Node, job: &Job, committed: f64) -> Option<u64> {
    let seconds = LEASE.as_secs_f64() - node.rtt_ms / 1_000.0;
    let remaining = seconds.mul_add(bandwidth(node), -committed);
    if committed > 0.0 && job.next_cost()?.to_f64()? > remaining {
        return None;
    }
    Some((remaining * 0.5).to_u64().unwrap_or_default())
}

pub(super) fn millis(node: &Node, expected: f64) -> u32 {
    if expected == 0.0 {
        return 0;
    }
    let seconds = (expected / bandwidth(node)).min(LEASE.as_secs_f64());
    (seconds * 1_000.0).ceil().to_u32().unwrap_or_default()
}
