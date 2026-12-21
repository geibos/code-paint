use super::{Dips, Instant, Phase, Snapshot};
use model::{ImageState, ImageStatus, Node};
use std::time::Duration;

fn running() -> Snapshot {
    Snapshot {
        phase: Phase::Running,
        coordinator: true,
        synced: true,
        queued: 300,
        accepted_ps: 40.0,
        ..Snapshot::default()
    }
}

#[test]
fn frames_do_not_move_the_baseline_or_repeat_an_incident() {
    let mut meter = Dips::default();
    let mut view = running();
    let start = Instant::now();
    view.http.pricing.status.limited = 6;
    meter.sample(start, &mut view);
    view.accepted_ps = 5.0;
    view.http.publish.status.limited = 2;
    view.http.board.status.server = 3;
    view.http.config.status.failed = 1;
    meter.sample(start + Duration::from_millis(990), &mut view);
    assert!(view.drops.is_empty(), "not a new second");
    for millis in [1000, 1010, 1200, 2000, 4000] {
        meter.sample(start + Duration::from_millis(millis), &mut view);
    }
    assert_eq!(view.drops.len(), 1, "one interruption");
    let line = &view.drops[0];
    assert!(line.contains("+1s accepted 40→5/s"), "{line}");
    assert!(line.contains("429 +2") && line.contains("5xx +3"), "{line}");
    assert!(line.contains("failed +1"), "{line}");
}

#[test]
fn sync_and_pipeline_changes_are_observations_not_rate_limit_claims() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    view.http.pricing.rate = 70.0;
    view.http.publish.slots.limit = 16;
    view.http.publish.status.limited = 1;
    meter.sample(start, &mut view);
    view.http.pricing.rate = 10.0;
    view.http.publish.slots.limit = 8;
    view.queues.publish.used = 19;
    view.http.publish.slots.used = 8;
    view.sync_detail = "reload: read".into();
    view.synced = false;
    view.accepted_ps = 0.0;
    meter.sample(start + Duration::from_secs(1), &mut view);
    let line = &view.drops[0];
    check_drop_details(line);
}

fn check_drop_details(line: &str) {
    assert!(line.contains("price 70→10/s"), "{line}");
    assert!(line.contains("POST slots 16→8"), "{line}");
    assert!(line.contains("POST backlog 11"), "{line}");
    assert!(line.contains("sync") && !line.contains("429"), "{line}");
    assert!(line.contains("reload: read"), "missing trigger: {line}");
}

#[test]
fn stalled_slots_track_time_without_completions_not_idle_time() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    view.http.pricing.slots.limit = 256;
    view.http.publish.slots.limit = 128;
    view.http.pricing.slots.used = 256;
    meter.sample(start, &mut view);
    view.http.publish.slots.used = 20;
    meter.sample(start + Duration::from_millis(500), &mut view);
    view.http.publish.total = 1;
    meter.sample(start + Duration::from_millis(800), &mut view);
    view.accepted_ps = 0.0;
    meter.sample(start + Duration::from_secs(1), &mut view);
    let line = &view.drops[0];
    assert!(line.contains("price 256/256 quiet 1000ms"), "{line}");
    assert!(line.contains("POST 20/128 quiet 200ms"), "{line}");
}

#[test]
fn only_uncertain_posts_left_still_explains_a_dip() {
    let mut meter = Dips::default();
    let mut view = running();
    let start = Instant::now();
    meter.sample(start, &mut view);
    view.queued = 0;
    view.deferred = 1;
    view.accepted_ps = 0.0;
    view.sync_detail = "uncertain: read".into();
    view.http.board.slots.used = 1;
    meter.sample(start + Duration::from_secs(1), &mut view);
    assert!(
        view.drops[0].contains("uncertain: read RGB"),
        "missing receipt check"
    );
}

#[test]
fn disconnect_and_lan_delay_compare_with_the_last_active_second() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    view.nodes = vec![Node {
        connected: true,
        name: "private node".to_owned(),
        ..Node::default()
    }];
    view.lan_ms[1] = 3.0;
    meter.sample(start, &mut view);
    view.lan_ms[1] = 80.0;
    view.http.last_problem = "private context".to_owned();
    view.nodes[0].connected = false;
    view.accepted_ps = 8.0;
    meter.sample(start + Duration::from_secs(1), &mut view);
    let line = &view.drops[0];
    assert!(line.contains("nodes 1→0"), "{line}");
    assert!(!line.contains("private"), "sensitive diagnostic text");
    assert!(line.contains("LAN p95 3→80 ms"), "{line}");
}

#[test]
fn paused_between_seconds_keeps_new_failures_without_inventing_a_rate() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    meter.sample(start, &mut view);
    view.phase = Phase::Paused;
    view.queued = 0;
    view.http.publish.status.limited = 1;
    view.sync_detail = "409: read".into();
    meter.sample(start + Duration::from_millis(800), &mut view);
    view.accepted_ps = 0.0;
    for phase in [Phase::Paused, Phase::Preparing, Phase::Running] {
        view.phase = phase;
        meter.sample(start + Duration::from_secs(5), &mut view);
    }
    view.queued = 300;
    meter.sample(start + Duration::from_secs(6), &mut view);
    assert_eq!(view.drops.len(), 1, "a single interruption spans recovery");
    let line = &view.drops[0];
    assert!(line.contains("429 +1") && !line.contains("→0/s"), "{line}");
    assert!(line.contains("409: read"), "lost the cause on interruption");
}

#[test]
fn immediate_recovery_failure_keeps_new_evidence_but_not_the_stale_rate() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    meter.sample(start, &mut view);
    view.phase = Phase::Paused;
    view.reconnects = 1;
    meter.sample(start + Duration::from_millis(500), &mut view);
    view.phase = Phase::Running;
    meter.sample(start + Duration::from_secs(3), &mut view);
    view.phase = Phase::Paused;
    view.http.board.status.server = 1;
    meter.sample(start + Duration::from_millis(3100), &mut view);
    assert_eq!(view.drops.len(), 2, "distinct failed attempts");
    assert!(view.drops[0].contains("WS disconnects +1"), "original loss");
    let retry = &view.drops[1];
    assert!(retry.contains("5xx +1"), "{retry}");
    assert!(!retry.contains("40/s"), "no fresh rate on retry");
}

#[test]
fn idle_defense_does_not_carry_rates_into_the_next_burst() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    view.images.push(ImageStatus {
        state: ImageState::Defending,
        total: 300,
        matching: 300,
        ..ImageStatus::default()
    });
    meter.sample(start, &mut view);
    view.queued = 0;
    view.synced = false;
    view.accepted_ps = 0.0;
    meter.sample(start + Duration::from_secs(1), &mut view);
    view.queued = 20;
    meter.sample(start + Duration::from_secs(2), &mut view);
    assert!(view.drops.is_empty(), "no active work interrupted");
}

#[test]
fn manual_pause_and_generation_switch_discard_stale_rates() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    meter.sample(start, &mut view);
    view.phase = Phase::Paused;
    meter.sample(start + Duration::from_millis(400), &mut view);
    view.phase = Phase::Running;
    meter.sample(start + Duration::from_secs(1), &mut view);
    view.accepted_ps = 0.0;
    meter.sample(start + Duration::from_secs(2), &mut view);
    view.accepted_ps = 30.0;
    meter.sample(start + Duration::from_secs(3), &mut view);
    view.generation = 2;
    view.accepted_ps = 1.0;
    meter.sample(start + Duration::from_secs(4), &mut view);
    assert!(view.drops.is_empty(), "stale rates crossed a boundary");
}

#[test]
fn recovery_rearms_detection_and_recent_incidents_replace_the_oldest() {
    let mut view = running();
    let mut meter = Dips::default();
    let start = Instant::now();
    for second in 0_u64..20 {
        view.accepted_ps = if second.is_multiple_of(2) { 40.0 } else { 5.0 };
        meter.sample(start + Duration::from_secs(second), &mut view);
    }
    assert_eq!(view.drops.len(), 8, "bounded history");
    assert!(view.drops[0].starts_with("+5s "), "oldest retained dip");
    assert!(view.drops[7].starts_with("+19s "), "latest dip last");
}
