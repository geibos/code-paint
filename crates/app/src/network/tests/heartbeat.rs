use super::{super::MAX_PEERS, Duration, Event, Node, Phase, Runtime, app, worker};

fn station(identity: &str) -> Node {
    Node {
        id: identity.into(),
        name: "same-hostname".into(),
        ..Node::default()
    }
}

fn sample(runtime: &mut Runtime, identity: &str, millis: u64) {
    runtime
        .network(Event::Heartbeat {
            node: identity.into(),
            rtt: Duration::from_millis(millis),
        })
        .expect("heartbeat");
}

#[test]
fn only_live_remote_pongs_contribute_to_history_and_running_metrics() {
    let mut runtime = app();
    runtime.online(station("same-name-a"));
    runtime.online(station("same-name-b"));
    runtime.view.phase = Phase::Running;
    sample(&mut runtime, "same-name-a", 7);
    sample(&mut runtime, "same-name-b", 11);
    runtime.stats(station("same-name-a"));
    runtime.offline("same-name-b");
    let local = runtime.local_node.id.clone();
    for ignored in [local.as_str(), "unknown", "same-name-b"] {
        sample(&mut runtime, ignored, 900);
    }
    let history = &runtime.view.rtt_history;
    assert_eq!(history.len(), 2, "no unknown or local peers");
    assert_eq!(history["same-name-a"], [Some(7.0)], "no repeated stats");
    assert_eq!(history["same-name-b"], [Some(11.0), None], "no late pong");
    runtime.metrics.refresh(&mut runtime.view);
    let p99 = runtime.view.lan_ms[2];
    assert!((p99 - 11.0).abs() < 0.1, "valid pongs only");
}

#[test]
fn worker_keeps_an_idle_coordinators_history_across_replacement_and_reconnect() {
    let mut runtime = worker();
    sample(&mut runtime, "leader", 2);
    runtime.online(station("other"));
    sample(&mut runtime, "other", 4);
    runtime.offline("other");
    runtime.offline("other");
    runtime.online(station("leader"));
    sample(&mut runtime, "leader", 8);
    let history = &runtime.view.rtt_history;
    assert_eq!(
        history["leader"],
        [Some(2.0), None, Some(8.0)],
        "gap on switch"
    );
    assert_eq!(history["other"], [Some(4.0), None], "only one disconnect");
}

#[test]
fn the_oldest_sample_is_retired_for_each_new_reading_or_gap() {
    let mut runtime = worker();
    for millis in 1..=61 {
        sample(&mut runtime, "leader", millis);
    }
    runtime.offline("leader");
    let history = &runtime.view.rtt_history["leader"];
    assert_eq!(history.len(), 60, "the gap shares the fixed window");
    assert_eq!(history.front(), Some(&Some(3.0)), "retire the oldest");
    assert_eq!(history.back(), Some(&None), "no fake zero");
}

#[test]
fn reusing_a_registry_slot_drops_only_the_displaced_history() {
    let mut runtime = app();
    runtime.online(station("old"));
    runtime.online(station("live"));
    sample(&mut runtime, "old", 5);
    sample(&mut runtime, "live", 7);
    runtime.offline("old");
    for index in 2..MAX_PEERS {
        runtime.online(station(&format!("peer-{index}")));
    }
    runtime.online(station("new"));
    sample(&mut runtime, "new", 9);
    let history = &runtime.view.rtt_history;
    assert!(!history.contains_key("old"), "registry released the old ID");
    assert_eq!(history["live"], [Some(7.0)], "unrelated peer unaffected");
    assert_eq!(history["new"], [Some(9.0)], "new peer starts fresh");
}

#[test]
fn node_transitions_and_notices_are_dated_and_distinguishable() {
    let mut runtime = app();
    runtime.online(station("exact-id"));
    runtime.offline("exact-id");
    let diagnostic = Event::Notice("LAN timeout".into());
    runtime.network(diagnostic).expect("notice");
    let [online, offline, notice] = runtime.view.logs.as_slice() else {
        panic!("expected two transitions and a diagnostic");
    };
    for line in [online, offline, notice] {
        assert!(line.contains("Z "), "UTC timestamp missing from {line}");
    }
    for line in [online, offline] {
        assert!(line.contains("same-hostname"), "missing peer name");
        assert!(line.contains("exact-id"), "missing peer ID");
    }
    assert!(online.contains("connected"), "connection not logged");
    assert!(offline.contains("offline"), "disconnect not logged");
    assert!(notice.contains("LAN timeout"), "missing diagnostic");
}
