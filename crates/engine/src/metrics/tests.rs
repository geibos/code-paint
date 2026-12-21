use super::Metrics;
use model::{Node, Snapshot};
use std::time::Duration;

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
    metrics.api(Duration::from_millis(15), true);
    metrics.refresh_at(&mut screen, frame_at(1_250));
    metrics.refresh_at(&mut screen, frame_at(2_000));
    assert_eq!(screen.accepted_history, [1, 0], "second boundary drifted");
    metrics.refresh_at(&mut screen, frame_at(65_000));
    assert_eq!(screen.accepted_history, vec![0; 60], "expired samples");
    assert_eq!(screen.compute_history.len(), 60, "charts stay aligned");
}
