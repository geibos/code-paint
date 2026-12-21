use model::{WaitReason, WaitStats};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);
const RESOLUTION: Duration = Duration::from_millis(50);
const EXACT: usize = 600;

#[derive(Default, PartialEq, Eq)]
enum State {
    #[default]
    Inactive,
    Busy,
    Waiting(WaitReason),
}

// Cumulative, disjoint durations: busy, unattributed wait, then WaitStats::reasons.
struct Point {
    instant: Instant,
    elapsed: [Duration; 10],
}

#[derive(Default)]
pub(crate) struct Waits {
    state: State,
    // Only coordinators allocate. After EXACT every second point advances by
    // >50 ms; one predecessor of the minute boundary is kept for interpolation.
    history: VecDeque<Point>,
}

impl Waits {
    pub(super) fn observe(&mut self, now: Instant, reason: Option<WaitReason>) {
        self.transition(now, reason.map_or(State::Busy, State::Waiting));
    }

    pub(super) fn suspend(&mut self, now: Instant) {
        self.transition(now, State::Inactive);
    }

    fn transition(&mut self, now: Instant, state: State) {
        if state == self.state {
            return;
        }
        let point = self.point(now);
        self.state = state;
        let history = &mut self.history;
        while history
            .get(1)
            .is_some_and(|next| now.duration_since(next.instant) >= WINDOW)
        {
            let _ = history.pop_front();
        }
        if merge_last(history, now) {
            let _ = history.pop_back();
        }
        history.push_back(point);
    }

    fn point(&self, now: Instant) -> Point {
        let mut point = Point {
            instant: now,
            elapsed: [Duration::ZERO; 10],
        };
        if let Some(last) = self.history.back() {
            point.elapsed = last.elapsed;
            point.accrue(&self.state, now.duration_since(last.instant));
        }
        point
    }

    pub(super) fn snapshot(&self, now: Instant) -> WaitStats {
        let end = self.point(now);
        let split = self
            .history
            .partition_point(|point| now.duration_since(point.instant) >= WINDOW);
        let Some(before) = split.checked_sub(1).and_then(|idx| self.history.get(idx)) else {
            return stats(end.elapsed);
        };
        let after = self.history.get(split).unwrap_or(&end);
        let overlap = WINDOW.saturating_sub(now.duration_since(after.instant));
        let fraction = overlap.div_duration_f64(after.instant.duration_since(before.instant));
        let mut elapsed = end.elapsed;
        // Only the interval straddling the cutoff can be partial. Its rate is exact
        // for a single state; interpolation of dense transitions affects at most 50 ms.
        for ((total, first), last) in elapsed.iter_mut().zip(&before.elapsed).zip(&after.elapsed) {
            let partial = last.saturating_sub(*first).mul_f64(fraction);
            *total = total.saturating_sub(*last).saturating_add(partial);
        }
        stats(elapsed)
    }
}

fn merge_last(history: &VecDeque<Point>, now: Instant) -> bool {
    history.back().is_some_and(|last| last.instant == now)
        || (history.len() >= EXACT
            && history
                .iter()
                .nth_back(1)
                .is_some_and(|prev| now.duration_since(prev.instant) <= RESOLUTION))
}

impl Point {
    const fn accrue(&mut self, state: &State, duration: Duration) {
        let [busy, unknown, reasons @ ..] = &mut self.elapsed;
        let counter = match state {
            State::Inactive => return,
            State::Busy => busy,
            State::Waiting(WaitReason::Unknown) => unknown,
            State::Waiting(WaitReason::Pricing) => &mut reasons[0],
            State::Waiting(WaitReason::Scheduler) => &mut reasons[1],
            State::Waiting(WaitReason::Compute) => &mut reasons[2],
            State::Waiting(WaitReason::Verify) => &mut reasons[3],
            State::Waiting(WaitReason::Journal) => &mut reasons[4],
            State::Waiting(WaitReason::Publish) => &mut reasons[5],
            State::Waiting(WaitReason::Sync) => &mut reasons[6],
            State::Waiting(WaitReason::Tail) => &mut reasons[7],
        };
        *counter = counter.saturating_add(duration);
    }
}

fn stats([busy, unknown, reasons @ ..]: [Duration; 10]) -> WaitStats {
    let waiting = unknown.saturating_add(reasons.iter().sum());
    WaitStats {
        observed_secs: busy.saturating_add(waiting).as_secs_f64(),
        waiting_secs: waiting.as_secs_f64(),
        reasons: reasons.map(|duration| duration.as_secs_f64()),
    }
}

#[cfg(test)]
mod tests;
