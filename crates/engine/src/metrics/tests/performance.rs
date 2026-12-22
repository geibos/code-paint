use super::{HttpOutcome, Metrics, Operation, Snapshot, timing};
use model::{Challenge, Node, Phase, Profile};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

fn running() -> (Metrics, Snapshot, Instant) {
    let mut metrics = Metrics::new().expect("histograms");
    let start = metrics.last;
    let mut screen = Snapshot {
        phase: Phase::Running,
        coordinator: true,
        generation: 7,
        synced: true,
        on_board: 2_000,
        accepted: 1_500,
        ..Snapshot::default()
    };
    metrics.refresh_at(&mut screen, start);
    (metrics, screen, start)
}

fn frame_at(start: Instant, seconds: u64) -> Instant {
    start
        .checked_add(Duration::from_secs(seconds))
        .expect("frame")
}

fn close(observed: Option<f64>, expected: f64) {
    assert!(
        observed.is_some_and(|rate| (rate - expected).abs() < 1.0e-9),
        "expected {expected}, got {observed:?}"
    );
}

#[test]
fn coverage_includes_receipts_before_the_first_dashboard_frame() {
    let (mut metrics, mut screen, _) = running();
    screen.generation = 8;
    metrics.begin_coverage(screen.generation, screen.on_board);
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 2_001;
    metrics.begin_coverage(screen.generation, screen.on_board);
    metrics.refresh_at(&mut screen, frame_at(Instant::now(), 2));
    assert!(
        screen.performance.net_ps.is_some_and(|rate| rate > 0.0),
        "lost first board update"
    );
    assert_eq!(
        screen.performance.net_ps, screen.performance.confirmed_ps,
        "lost first receipt"
    );
}

#[test]
fn signed_board_change_is_not_the_number_of_receipts() {
    let (mut metrics, mut screen, start) = running();
    metrics.api(Operation::Pricing, timing(2), HttpOutcome::Success);
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Status(409));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 1_991;
    metrics.refresh_at(&mut screen, frame_at(start, 4));
    close(screen.performance.confirmed_ps, 0.25);
    close(screen.performance.net_ps, -2.25);
    assert!(screen.performance.expected_ps.is_none(), "no quotes");
    assert!(screen.performance.efficiency.is_none(), "no forecast");
}

const fn price(bits: u8, kib: u32) -> Challenge {
    Challenge {
        epoch: [0; 16],
        bits,
        kib,
    }
}

fn worker(active_rate: f64) -> Node {
    Node {
        connected: true,
        capacity: 1,
        active_rate,
        profile: Profile {
            cpu_hps: 4.0,
            gpu_hps: 8.0,
            ..Profile::default()
        },
        ..Node::default()
    }
}

#[test]
fn forecast_weights_actual_memory_and_difficulty_of_each_reply() {
    let (mut metrics, mut screen, start) = running();
    let mut offline = worker(50_000.0);
    offline.connected = false;
    let mut disabled = worker(12_345.0);
    disabled.capacity = 0;
    screen.nodes = vec![worker(4_096.0), worker(0.0), offline, disabled];
    metrics.quote(price(2, 1_024));
    metrics.quote(price(2, 3_072));
    metrics.quote(price(4, 512));
    screen.on_board = 1_997;
    metrics.refresh_at(&mut screen, frame_at(start, 2));
    let stats = screen.performance;
    assert_eq!(stats.prices, BTreeMap::from([(2, 2), (4, 1)]), "GET mix");
    close(stats.mean_hashes, 8.0);
    close(stats.mean_kib_hashes, 8_192.0);
    close(stats.expected_ps, 2.0);
    close(stats.efficiency, -0.75);
}

#[test]
fn forecast_follows_worker_availability_without_waiting_for_another_quote() {
    let (mut metrics, mut screen, start) = running();
    metrics.quote(price(1, 512));
    screen.on_board = 2_006;
    metrics.refresh_at(&mut screen, frame_at(start, 1));
    assert!(screen.performance.expected_ps.is_none(), "no capacity");
    screen.nodes.push(worker(1_024.0));
    metrics.refresh_at(&mut screen, frame_at(start, 2));
    close(screen.performance.efficiency, 3.0);
    screen.nodes.clear();
    metrics.refresh_at(&mut screen, frame_at(start, 3));
    assert!(screen.performance.expected_ps.is_none(), "all offline");
    assert!(screen.performance.efficiency.is_none(), "no denominator");
    close(screen.performance.net_ps, 2.0);
}

#[test]
fn a_gap_longer_than_the_window_requires_a_new_baseline() {
    let (mut metrics, mut screen, start) = running();
    metrics.quote(price(3, 256));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 2_005;
    metrics.refresh_at(&mut screen, frame_at(start, 1));
    metrics.refresh_at(&mut screen, frame_at(start, 90));
    assert!(screen.performance.prices.is_empty(), "stale prices");
    assert!(screen.performance.confirmed_ps.is_none(), "no interval");
    assert!(screen.performance.net_ps.is_none(), "old board expired");
    screen.on_board = 2_009;
    metrics.refresh_at(&mut screen, frame_at(start, 92));
    close(screen.performance.net_ps, 2.0);
    close(screen.performance.confirmed_ps, 0.0);
}

#[test]
fn expiry_removes_only_the_old_interval_even_after_a_late_frame() {
    let (mut metrics, mut screen, start) = running();
    metrics.quote(price(80, 4_096));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 2_123;
    metrics.refresh_at(&mut screen, frame_at(start, 1));
    metrics.quote(price(2, 512));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 2_183;
    metrics.refresh_at(&mut screen, frame_at(start, 2));
    metrics.refresh_at(&mut screen, frame_at(start, 61));
    let stats = &screen.performance;
    assert_eq!(stats.prices, BTreeMap::from([(2, 1)]), "recent prices");
    close(stats.mean_hashes, 4.0);
    close(stats.mean_kib_hashes, 2_048.0);
    close(stats.confirmed_ps, 1.0 / 60.0);
    close(stats.net_ps, 1.0);
    close(Some(stats.seconds), 60.0);
}

#[test]
fn a_quiet_minute_expires_the_forecast_and_keeps_measured_zeroes() {
    let (mut metrics, mut screen, start) = running();
    screen.nodes.push(worker(1_024.0));
    metrics.quote(price(1, 512));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    screen.on_board = 2_001;
    metrics.refresh_at(&mut screen, frame_at(start, 1));
    close(screen.performance.expected_ps, 1.0);
    for second in 2..=62 {
        metrics.refresh_at(&mut screen, frame_at(start, second));
    }
    let stats = screen.performance;
    assert!(stats.prices.is_empty(), "stale quotes");
    assert!(stats.mean_hashes.is_none(), "stale difficulty");
    assert!(stats.mean_kib_hashes.is_none(), "stale work");
    assert!(stats.expected_ps.is_none(), "stale forecast");
    assert!(stats.efficiency.is_none(), "stale efficiency");
    close(stats.net_ps, 0.0);
    close(stats.confirmed_ps, 0.0);
}

#[test]
fn starting_a_different_generation_drops_previous_work_and_board_counts() {
    let (mut metrics, mut screen, start) = running();
    metrics.quote(price(2, 512));
    metrics.api(Operation::Publish, timing(2), HttpOutcome::Success);
    metrics.refresh_at(&mut screen, frame_at(start, 2));
    screen.generation = 8;
    screen.on_board = 5;
    metrics.refresh_at(&mut screen, frame_at(start, 3));
    assert!(screen.performance.net_ps.is_none(), "new job baseline");
    assert!(screen.performance.prices.is_empty(), "old prices");
    screen.on_board = 11;
    metrics.refresh_at(&mut screen, frame_at(start, 5));
    close(screen.performance.net_ps, 3.0);
    close(screen.performance.confirmed_ps, 0.0);
}

#[test]
fn unsynced_frames_and_previews_do_not_count_as_coverage_or_resume_work() {
    for phase in [
        Phase::Running,
        Phase::Paused,
        Phase::Preparing,
        Phase::Ready,
    ] {
        assert_fresh_baseline(phase);
    }
}

fn assert_fresh_baseline(phase: Phase) {
    let (mut metrics, mut screen, start) = running();
    metrics.quote(price(2, 512));
    screen.phase = phase;
    screen.synced = phase != Phase::Running;
    metrics.refresh_at(&mut screen, frame_at(start, 3));
    assert!(screen.performance.prices.is_empty(), "inactive");
    screen.phase = Phase::Running;
    screen.synced = true;
    screen.on_board = 30_000;
    metrics.refresh_at(&mut screen, frame_at(start, 7));
    assert!(screen.performance.net_ps.is_none(), "no preexisting gain");
    screen.on_board = 29_994;
    metrics.refresh_at(&mut screen, frame_at(start, 9));
    close(screen.performance.net_ps, -3.0);
}
