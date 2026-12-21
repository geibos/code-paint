use super::{Duration, Instant, WaitReason, Waits};

#[track_caller]
fn seconds(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-9,
        "{actual} s, expected {expected} s"
    );
}

#[test]
fn irregular_ticks_and_frames_do_not_reweight_or_repeat_intervals() {
    let start = Instant::now();
    let mut waits = Waits::default();
    waits.observe(start, Some(WaitReason::Pricing));
    for millis in 1..=500 {
        let now = start + Duration::from_millis(millis);
        waits.observe(now, Some(WaitReason::Pricing));
        let _ = waits.snapshot(now);
    }
    waits.observe(start + Duration::from_millis(750), None);
    waits.observe(start + Duration::from_secs(7), Some(WaitReason::Journal));
    let stats = waits.snapshot(start + Duration::from_secs(10));
    seconds(stats.observed_secs, 10.0);
    seconds(stats.waiting_secs, 3.75);
    seconds(stats.reasons[0], 0.75);
    seconds(stats.reasons[4], 3.0);
}

#[test]
fn pauses_age_history_without_entering_the_denominator() {
    let start = Instant::now();
    let mut waits = Waits::default();
    waits.observe(start, Some(WaitReason::Publish));
    waits.suspend(start + Duration::from_millis(8250));
    waits.suspend(start + Duration::from_secs(20));
    let paused = waits.snapshot(start + Duration::from_millis(68_125));
    seconds(paused.observed_secs, 0.125);
    seconds(paused.reasons[5], 0.125);
    let resume = start + Duration::from_millis(68_250);
    waits.observe(resume, Some(WaitReason::Unknown));
    let stats = waits.snapshot(resume + Duration::from_secs(2));
    seconds(stats.observed_secs, 2.0);
    seconds(stats.waiting_secs, 2.0);
    seconds(stats.reasons.iter().sum(), 0.0);
}

#[test]
fn sparse_open_and_closed_intervals_are_clipped_at_the_exact_cutoff() {
    let start = Instant::now();
    let mut waits = Waits::default();
    waits.observe(start, Some(WaitReason::Sync));
    let later = start + Duration::from_secs(3600);
    let open = waits.snapshot(later);
    seconds(open.reasons[6], 60.0);
    waits.observe(later, None);
    waits.observe(later, Some(WaitReason::Tail));
    let stats = waits.snapshot(later + Duration::from_millis(59_999));
    seconds(stats.reasons[6], 0.001);
    seconds(stats.reasons[7], 59.999);
    seconds(stats.waiting_secs, 60.0);
}

fn burst(start: Instant) -> Waits {
    let mut waits = Waits::default();
    let instant = |millis| start.checked_add(Duration::from_millis(millis)).unwrap();
    waits.observe(start, Some(WaitReason::Compute));
    for millis in (40_000..60_000).step_by(4) {
        waits.observe(instant(millis), Some(WaitReason::Verify));
        waits.observe(instant(millis.saturating_add(1)), None);
    }
    waits.suspend(instant(60_000));
    waits
}

#[test]
fn a_burst_of_short_waits_does_not_evict_earlier_work() {
    let start = Instant::now();
    let stats = burst(start).snapshot(start + Duration::from_secs(60));
    seconds(stats.observed_secs, 60.0);
    seconds(stats.waiting_secs, 45.0);
    seconds(stats.reasons[2], 40.0);
    seconds(stats.reasons[3], 5.0);
}

#[test]
fn cutoff_inside_a_burst_preserves_the_duty_cycle() {
    let start = Instant::now();
    let waits = burst(start);
    let aged = waits.snapshot(start + Duration::from_secs(110));
    seconds(aged.observed_secs, 10.0);
    assert!(
        (aged.waiting_secs - 2.5).abs() < 0.002,
        "1 ms out of every 4"
    );
    seconds(aged.reasons[2], 0.0);
    let expired = waits.snapshot(start + Duration::from_secs(120));
    seconds(expired.observed_secs, 0.0);
}
