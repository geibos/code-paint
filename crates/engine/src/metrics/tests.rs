use super::{HttpOutcome, Metrics, Operation, RequestTiming};
use model::{Node, RequestStats, Snapshot, Stage, StatusCounts};
use std::time::{Duration, Instant};

mod performance;

fn active(cpu_hps: f64, gpu_hps: f64) -> Node {
    Node {
        connected: true,
        busy: true,
        job_active: true,
        cpu_hps,
        gpu_hps,
        ..Node::default()
    }
}

#[test]
fn cluster_rate_counts_waiting_but_not_offline_nodes() {
    let mut metrics = Metrics::new().expect("histograms");
    let mut screen = Snapshot::default();
    let mut waiting = active(200.0, 300.0);
    waiting.busy = false;
    let mut offline = active(0.0, 5000.0);
    offline.connected = false;
    screen.nodes.extend([active(150.0, 0.0), waiting, offline]);
    let frame = metrics
        .last
        .checked_add(Duration::from_secs(1))
        .expect("next frame");
    metrics.refresh_at(&mut screen, frame);
    assert_eq!(
        screen.compute_history,
        [650],
        "count each online device once"
    );
}

#[test]
fn a_late_frame_does_not_shift_the_next_second() {
    let mut metrics = Metrics::new().expect("histograms");
    let start = metrics.last;
    let frame_at = |millis| {
        start
            .checked_add(Duration::from_millis(millis))
            .expect("frame time")
    };
    let mut screen = Snapshot::default();
    metrics.api(Operation::Publish, timing(15), HttpOutcome::Success);
    metrics.refresh_at(&mut screen, frame_at(1_250));
    metrics.refresh_at(&mut screen, frame_at(2_000));
    assert_eq!(screen.accepted_history, [1, 0], "second boundary drifted");
    metrics.refresh_at(&mut screen, frame_at(65_000));
    assert_eq!(screen.accepted_history, vec![0; 60], "expired samples");
    assert_eq!(screen.compute_history.len(), 60, "charts stay aligned");
}

#[test]
fn local_event_wait_and_processing_do_not_inflate_heartbeat_rtt() {
    let mut metrics = Metrics::new().expect("histograms");
    metrics.lan_event(Duration::from_millis(72), Duration::from_millis(5));
    metrics.lan(12.0);
    let mut screen = Snapshot::default();
    metrics.refresh_at(&mut screen, next_second(metrics.last));
    let observed = screen.diagnostics;
    assert_eq!(observed.lan_events, 1, "one timestamped event");
    assert!((screen.lan_ms[1] - 12.0).abs() < 0.2, "RTT from pong only");
    assert!(
        (observed.lan_queue_ms[1] - 72.0).abs() < 1.0,
        "channel wait"
    );
    assert!((observed.lan_handle_ms[1] - 5.0).abs() < 0.1, "service");
}

fn timing(millis: u64) -> RequestTiming {
    RequestTiming {
        start: Duration::from_millis(2),
        service: Duration::from_millis(millis),
        delivery: Duration::from_millis(7),
    }
}

fn next_second(now: Instant) -> Instant {
    now.checked_add(Duration::from_secs(1)).expect("next frame")
}

fn assert_price_percentiles(price: &RequestStats) {
    for (measured, expected) in price.service_ms.into_iter().zip([50.0, 95.0, 99.0]) {
        assert!(
            (measured - expected).abs() < 0.6,
            "price percentile {expected}"
        );
    }
    assert!((price.start_ms - 2.0).abs() < 0.1, "task launch");
    assert!((price.delivery_ms - 7.0).abs() < 0.1, "actor delivery");
}

#[test]
fn operation_latencies_are_independent_and_accumulate_across_rate_buckets() {
    let mut metrics = Metrics::new().expect("histograms");
    let mut screen = Snapshot::default();
    for millis in 1..=100 {
        metrics.api(Operation::Pricing, timing(millis), HttpOutcome::Success);
    }
    metrics.api(Operation::Publish, timing(500), HttpOutcome::Success);
    metrics.refresh_at(&mut screen, next_second(metrics.last));
    assert_price_percentiles(&screen.http.pricing);
    assert!(
        (screen.http.pricing.rate - 100.0).abs() < 0.01,
        "price rate"
    );
    assert!(screen.http.publish.service_ms[0] >= 500.0, "POST only");
    metrics.refresh_at(&mut screen, next_second(metrics.last));
    assert!(screen.http.pricing.rate.abs() < 0.01, "expired bucket");
    assert_eq!(screen.http.pricing.total, 100, "pass total");
    assert_price_percentiles(&screen.http.pricing);
}

const EACH_OUTCOME: StatusCounts = StatusCounts {
    success: 1,
    invalid: 1,
    forbidden: 1,
    conflicts: 1,
    limited: 1,
    server: 1,
    other: 1,
    failed: 1,
};

#[test]
fn all_read_outcomes_reach_the_first_frame_without_overwriting_slots() {
    let mut metrics = Metrics::new().expect("histograms");
    let mut screen = Snapshot::default();
    let slots = Stage { used: 1, limit: 1 };
    screen.http.board.slots = slots;
    for code in [400, 403, 409, 429, 503, 307] {
        metrics.api(Operation::Board, timing(2), HttpOutcome::Status(code));
    }
    metrics.api(Operation::Board, timing(4), HttpOutcome::Failed);
    metrics.api(Operation::Board, timing(1), HttpOutcome::Success);
    metrics.refresh_at(&mut screen, metrics.last);
    let board = screen.http.board;
    assert_eq!(board.total, 8, "no second elapsed");
    assert_eq!(board.slots, slots, "preserve admission state");
    assert_eq!(board.status, EACH_OUTCOME, "one class per call");
}

#[test]
fn every_call_contributes_to_aggregate_rate_but_only_confirmed_posts_to_acceptance() {
    let mut metrics = Metrics::new().expect("histograms");
    let mut screen = Snapshot::default();
    metrics.api(Operation::Pricing, timing(10), HttpOutcome::Success);
    metrics.api(Operation::Publish, timing(10), HttpOutcome::Success);
    metrics.api(Operation::Config, timing(10), HttpOutcome::Success);
    metrics.api(Operation::Board, timing(10), HttpOutcome::Success);
    metrics.api(Operation::Publish, timing(20), HttpOutcome::Status(409));
    metrics.refresh_at(&mut screen, next_second(metrics.last));
    assert!((screen.requests_ps - 5.0).abs() < 0.01, "all requests");
    assert!((screen.accepted_ps - 1.0).abs() < 0.01, "POST success");
    assert!((screen.http.config.rate - 1.0).abs() < 0.01, "config only");
    assert!((screen.http.board.rate - 1.0).abs() < 0.01, "RGB only");
    assert!((screen.http.publish.rate - 2.0).abs() < 0.01, "all POSTs");
    assert_eq!(screen.accepted_history, [1], "only POST successes");
}
