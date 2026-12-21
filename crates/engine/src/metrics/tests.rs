use super::Metrics;
use model::Snapshot;
use std::time::Duration;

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
