use super::{Counters, Duration, Instant, Node, Throughput};

fn readout(hashes: u64, millis: u64) -> Counters {
    Counters {
        cpu: hashes,
        gpu: hashes.saturating_mul(2),
        units: hashes.saturating_mul(192),
        active: Duration::from_millis(millis),
    }
}

#[test]
fn network_gaps_affect_wall_rate_not_active_capacity() {
    let start = Instant::now();
    let mut meter = Throughput::new(start);
    let mut node = Node::default();
    let total = readout(250, 250);
    meter.sample(&mut node, total, start + Duration::from_millis(250));
    assert!(
        (node.cpu_hps - 1000.0).abs() < 0.01,
        "first frame sees live work"
    );
    meter.sample(&mut node, total, start + Duration::from_secs(1));
    assert!((node.cpu_hps - 250.0).abs() < 0.01, "CPU includes the gap");
    assert!((node.gpu_hps - 500.0).abs() < 0.01, "GPU includes the gap");
    assert!((node.utilization - 0.25).abs() < 0.001, "250 ms active");
    assert!(
        (node.active_rate - 192_000.0).abs() < 0.01,
        "no penalty for waiting"
    );
}

#[test]
fn idle_node_ages_out_and_new_work_is_not_counted_twice() {
    let start = Instant::now();
    let mut meter = Throughput::new(start);
    let mut node = Node::default();
    for tick in 1..=4 {
        meter.sample(
            &mut node,
            readout(200, 500),
            start + Duration::from_secs(tick),
        );
    }
    assert!(
        node.cpu_hps.abs() < 0.01 && node.gpu_hps.abs() < 0.01,
        "idle rates expire"
    );
    assert!(node.utilization.abs() < 0.001, "idle use expires");
    meter.sample(&mut node, readout(500, 750), start + Duration::from_secs(5));
    assert!(
        (node.cpu_hps - 100.0).abs() < 0.01,
        "count only 300 new hashes over 3s"
    );
}
