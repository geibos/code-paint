use anyhow::{Result, ensure};
use model::{
    Diagnostics, HttpStats, JournalStats, Phase, RequestStats, Stage, StatusCounts, WaitStats,
};

use super::{Key, Operator, loaded_cluster, running};

mod observations;

fn peers() -> Operator {
    let mut snapshot = running();
    let remote = |identity: &str| model::Node {
        id: identity.into(),
        name: "render".into(),
        ..super::next_node()
    };
    snapshot.nodes = vec![super::computing(), remote("alpha"), remote("bravo")];
    snapshot.rtt_history = [
        ("alpha".into(), [Some(8.0), None, Some(0.025)].into()),
        ("bravo".into(), [Some(2.0), Some(4.0), None].into()),
    ]
    .into();
    Operator::new(snapshot)
}

#[test]
fn peer_history_follows_arrow_selection_and_disconnects() -> Result<()> {
    let mut user = peers();
    ensure!(user.key('3').is_none());
    let local = user.screen(50, 15)?.text;
    ensure!(!local.contains("RTT ms"), "{local}");
    ensure!(user.press(Key::Down).is_none());
    for (width, height) in [(50, 15), (78, 24), (140, 46)] {
        let text = user.screen(width, height)?.text;
        check_rows(
            &text,
            &["RTT ms", "last 0.025", "peak 8.0", "█×▁", "scheduler"],
        )?;
    }
    ensure!(user.press(Key::Down).is_none() && user.key('z').is_none());
    let bravo = user.screen(50, 15)?.text;
    check_rows(&bravo, &["last --", "peak 4.0", "▄█×", "bravo"])?;
    ensure!(!bravo.contains("0.025"), "{bravo}");
    ensure!(user.press(Key::Up).is_none());
    check_rows(&user.screen(50, 15)?.text, &["last 0.025", "alpha"])
}

#[test]
fn peer_history_waits_for_fresh_samples_after_disconnect() -> Result<()> {
    let mut user = peers();
    ensure!(user.key('3').is_none() && user.press(Key::Down).is_none());
    ensure!(user.press(Key::Down).is_none() && user.key('z').is_none());
    for connected in [false, true] {
        user.snapshot.nodes[2].connected = connected;
        check_rows(&user.screen(50, 15)?.text, &["last --", "peak 4.0", "▄█×"])?;
    }
    let _ = user
        .snapshot
        .rtt_history
        .insert("bravo".into(), [Some(4.0), None, Some(2.0)].into());
    check_rows(&user.screen(50, 15)?.text, &["last 2.0", "peak 4.0", "█×▄"])
}

#[test]
fn compact_peer_plot_keeps_all_sixty_samples_and_marks_the_gap() -> Result<()> {
    let mut user = peers();
    let history = [Some(8.0), None]
        .into_iter()
        .chain([Some(1.0); 58])
        .collect();
    let _ = user.snapshot.rtt_history.insert("alpha".into(), history);
    ensure!(user.key('3').is_none() && user.press(Key::Down).is_none());
    for width in [50, 80] {
        let text = user.screen(width, 15)?.text;
        ensure!(text.matches('▁').count() == 58, "{text}");
        check_rows(&text, &["█×", "60/60", "last 1.0", "peak 8.0", "scheduler"])?;
    }
    Ok(())
}

#[test]
fn compact_log_keeps_latest_sync_duration_and_browses_drops_separately() -> Result<()> {
    let mut user = coordinator();
    user.snapshot.drops = vec!["+14s 409 check".into(), "+26s timer refresh".into()];
    let start = "13:21:42.921Z +26s Sync start 409 background deferred 142";
    let end = "13:21:43.123Z +27s Sync interrupted 409 background after 202 ms: reload";
    user.snapshot.logs = vec!["older".into(), start.into(), end.into()];
    ensure!(user.key('6').is_none() && user.key('z').is_none());
    let latest = user.screen(50, 15)?.text;
    check_rows(&latest, &["+26s timer", "13:21:43.123Z +27s", "409"])?;
    check_rows(&latest, &["background", "202 ms", "reload"])?;
    ensure!(user.press(Key::Up).is_none() && user.press(Key::PageUp).is_none());
    let earlier = user.screen(50, 15)?.text;
    check_rows(
        &earlier,
        &["+14s 409", "13:21:42.921Z +26s", "deferred 142"],
    )?;
    ensure!(!earlier.contains("reload") && !earlier.contains("timer refresh"));
    ensure!(user.press(Key::PageDown).is_none() && user.press(Key::Down).is_none());
    check_rows(&user.screen(50, 15)?.text, &["202 ms", "timer refresh"])
}

fn pricing() -> RequestStats {
    let slots = Stage {
        used: 128,
        limit: 128,
    };
    RequestStats {
        slots,
        rate: 123.5,
        total: 456,
        service_ms: [11.1, 22.2, 33.3],
        start_ms: 0.4,
        delivery_ms: 5.5,
        status: StatusCounts {
            success: 456,
            ..StatusCounts::default()
        },
    }
}

fn publish() -> RequestStats {
    RequestStats {
        slots: Stage { used: 7, limit: 64 },
        rate: 19.0,
        total: 128,
        service_ms: [14.0, 28.0, 42.0],
        start_ms: 3.5,
        delivery_ms: 6.5,
        status: StatusCounts {
            success: 100,
            invalid: 1,
            forbidden: 2,
            conflicts: 3,
            limited: 4,
            server: 5,
            other: 6,
            failed: 7,
        },
    }
}

fn board() -> RequestStats {
    RequestStats {
        slots: Stage { used: 0, limit: 1 },
        total: 1,
        service_ms: [100.0; 3],
        status: StatusCounts {
            success: 1,
            ..StatusCounts::default()
        },
        ..RequestStats::default()
    }
}

fn coordinator() -> Operator {
    let mut user = loaded_cluster();
    let snapshot = &mut user.snapshot;
    snapshot.dry_run = false;
    snapshot.lan_ms = [1.0, 2.0, 3.0];
    snapshot.requests_ps = 142.5;
    snapshot.reconnects = 17;
    snapshot.conflicts = 3;
    snapshot.http = http();
    snapshot.http.config.slots = Stage { used: 1, limit: 1 };
    user
}

fn http() -> HttpStats {
    HttpStats {
        pricing: pricing(),
        publish: publish(),
        config: RequestStats::default(),
        board: board(),
        base_quotes: 400,
        other_quotes: 56,
        last_problem: "POST 409 price changed".into(),
        conflict_bits: Some(12),
        pricing_pressure: 0.375,
        publish_pressure: 0.625,
    }
}

fn saturated() -> Operator {
    let mut user = coordinator();
    let full = Stage {
        used: 1024,
        limit: 1024,
    };
    user.snapshot.http.pricing.slots = full;
    user.snapshot.http.publish.slots = full;
    user.snapshot.http.publish_pressure = 1.0;
    user.snapshot.http.pricing.rate = 999_999.0;
    user.snapshot.http.pricing.service_ms = [0.0001, 0.025, 345_678.0];
    user
}

#[test]
fn network_pages_keep_full_windows_and_backpressure_during_drain() -> Result<()> {
    let mut user = saturated();
    let compact = user.screen(78, 24)?.text;
    ensure!(compact.matches("1024/1024").count() == 2, "{compact}");
    ensure!(compact.contains("POST stall 100.0%"), "{compact}");
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    user.snapshot.http.publish.slots.limit = 768;
    let text = user.screen(50, 24)?.text;
    check_rows(
        &text,
        &[
            "GET price 1024/1024 1.0M <0.001 0.025 345678",
            "POST 1024/768",
            "37.5%",
            "100.0%",
            "POST 409",
            "429",
        ],
    )
}

fn measurements() -> Diagnostics {
    Diagnostics {
        lan_events: 100,
        lan_queue_ms: [0.0, 0.002, 0.099],
        lan_handle_ms: [1.2, 3.4, 5.6],
        journal: JournalStats {
            transactions: 21,
            failures: 2,
            last_rows: 512,
            max_rows: 1024,
            rows: 5678,
            queue_ms: [2.0, 4.0, 6.0],
            service_ms: [3.0, 5.0, 7.0],
            delivery_ms: [4.0, 6.0, 8.0],
        },
        waits: WaitStats {
            observed_secs: 42.0,
            waiting_secs: 36.5,
            reasons: [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0],
        },
    }
}

const DIAGNOSTICS: &[&str] = &[
    "LAN events 100 p50 p95 p99",
    "LAN queue 0.0 0.002 0.099",
    "LAN handler 1.2 3.4 5.6",
    "SQLite queue 2.0 4.0 6.0",
    "SQLite service 3.0 5.0 7.0",
    "SQLite delivery 4.0 6.0 8.0",
    "SQLite tx 21 failed 2",
    "Rows 5678 last 512 max 1024",
    "60s",
    "36.50s of 42.00s",
    "Pricing 1.00",
    "Scheduler 2.00",
    "Compute 3.00",
    "Verify 4.00",
    "Journal 5.00",
    "Publish 6.00",
    "Sync 7.00",
    "Tail 8.00",
    "Unknown 0.50",
];

fn check_rows(text: &str, expected: &[&str]) -> Result<()> {
    let rows = text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect::<Vec<_>>();
    for field in expected {
        ensure!(
            rows.iter().any(|row| row.contains(field)),
            "missing {field}: {text}"
        );
    }
    Ok(())
}

#[test]
fn tall_network_shows_http_transport_and_local_timings_together() -> Result<()> {
    let mut user = coordinator();
    user.snapshot.diagnostics = measurements();
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    for width in [50, 120] {
        let text = user.screen(width, 36)?.text;
        check_rows(&text, DIAGNOSTICS)?;
        for field in ["LAN RTT", "1.0 / 2.0 / 3.0", "POST 409", "429", "Delivery"] {
            ensure!(text.contains(field), "missing {field}: {text}");
        }
    }
    Ok(())
}

fn browse(width: u16, height: u16, pages: u8) -> Result<String> {
    let mut user = coordinator();
    user.snapshot.diagnostics = measurements();
    ensure!(user.key('4').is_none() && user.key('z').is_none());
    let first = user.screen(width, height)?.text;
    ensure!(first.contains("↑↓"), "{first}");
    let mut text = first.clone();
    for _ in 1..pages {
        ensure!(user.press(Key::Down).is_none());
        text.push_str(&user.screen(width, height)?.text);
    }
    ensure!(user.press(Key::Down).is_none());
    ensure!(user.screen(width, height)?.text == first);
    ensure!(user.press(Key::Up).is_none());
    ensure!(user.screen(width, height)?.text.contains("HTTP requested"));
    ensure!(user.press(Key::Up).is_none());
    ensure!(user.screen(width, height)?.text.contains("Tail"));
    ensure!(user.key('z').is_none());
    ensure!(user.key('z').is_none());
    ensure!(user.screen(width, height)?.text == first);
    Ok(text)
}

#[test]
fn short_network_pages_reach_every_section_then_return_to_http() -> Result<()> {
    for (width, height, pages) in [(50, 15, 5), (80, 24, 3)] {
        let text = browse(width, height, pages)?;
        check_rows(&text, DIAGNOSTICS)?;
        for field in ["429", "Outcomes", "Wait p95", "POST 409 price changed"] {
            ensure!(text.contains(field), "missing {field}: {text}");
        }
    }
    Ok(())
}

#[test]
fn absent_samples_have_no_percentiles_or_idle_times() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    let blank = user.screen(50, 36)?.text;
    check_rows(
        &blank,
        &[
            "LAN queue -- -- --",
            "SQLite service -- -- --",
            "Idle · last 60s --",
        ],
    )?;
    Ok(())
}

#[test]
fn single_events_distinguish_measured_zero_from_missing_samples() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    let diagnostics = &mut user.snapshot.diagnostics;
    diagnostics.lan_events = 1;
    diagnostics.journal.transactions = 1;
    diagnostics.journal.failures = 1;
    diagnostics.waits.observed_secs = 0.001;
    let observed = user.screen(50, 36)?.text;
    check_rows(
        &observed,
        &[
            "LAN queue 0.0 0.0 0.0",
            "SQLite service 0.0 0.0 0.0",
            "SQLite tx 1 failed 1",
            "0.00s of <0.01s",
        ],
    )
}

#[test]
fn dashboard_separates_request_slots_from_publish_backlog() -> Result<()> {
    let user = coordinator();
    for width in [78, 120, 160] {
        let text = user.screen(width, 24)?.text;
        for metrics in [
            ["GET price", "128/128", "123.5/s", "p95 22.2"],
            ["POST", "7/64", "19.0/s", "p95 28.0"],
        ] {
            ensure!(
                text.lines()
                    .any(|row| metrics.iter().all(|field| row.contains(field))),
                "{text}"
            );
        }
        for field in ["Price stall 37.5%", "LAN", "142.5 req/s", "Publish 512"] {
            ensure!(text.contains(field), "missing {field}: {text}");
        }
    }
    Ok(())
}

const EXPECTED: &[&str] = &[
    "Slots req/s p50 p95 p99",
    "GET price 128/128 123.5 11.1 22.2 33.3",
    "POST 7/64 19.0 14.0 28.0 42.0",
    "GET config 1/1 0.0 -- -- --",
    "GET RGB 0/1 0.0 100.0 100.0 100.0",
    "Start Delivery Total OK",
    "GET price 0.4 5.5 456 456",
    "POST 3.5 6.5 128 100",
    "400 403 409 429 5xx",
    "POST 1 2 3 4 5 6 7",
    "Base 400",
    "Other 56",
    "409: 12 bits",
    "POST 409 price changed",
    "Reconnects 17",
    "1.0 / 2.0 / 3.0",
];

#[test]
fn expanded_network_keeps_waits_and_outcomes_with_their_operations() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    for width in [50, 80, 144] {
        let text = user.screen(width, 24)?.text;
        check_rows(&text, EXPECTED)?;
    }
    ensure!(user.key('z').is_none());
    ensure!(user.screen(80, 24)?.text.contains("5 Canvas"));
    Ok(())
}

#[test]
fn minimum_network_preserves_draining_slots_and_last_rejection() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    user.snapshot.http.pricing.slots.limit = 96;
    let text = user.screen(50, 15)?.text;
    for field in [
        "128/96",
        "7/64",
        "37.5%",
        "409: 12 bits",
        "price changed",
        "LAN",
    ] {
        ensure!(text.contains(field), "missing {field}: {text}");
    }
    Ok(())
}

#[test]
fn new_simulation_drops_the_previous_live_rejection_and_window() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    user.snapshot = running();
    user.state.sync(&user.snapshot);
    let simulation = user.screen(50, 15)?.text;
    ensure!(
        simulation.contains("Simulated") && simulation.contains("GET price"),
        "{simulation}"
    );
    for field in ["12 bits", "price changed", "37.5%", "0/0", "128/96"] {
        ensure!(!simulation.contains(field), "stale {field}: {simulation}");
    }
    Ok(())
}

#[test]
fn switching_to_a_dry_preview_never_relabels_the_previous_live_pass() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    user.snapshot.phase = Phase::Paused;
    let paused = user.screen(50, 15)?.text;
    ensure!(
        paused.contains("price changed") && !paused.contains("Price stall"),
        "{paused}"
    );
    user.snapshot.dry_run = true;
    user.snapshot.phase = Phase::Preparing;
    let preview = user.screen(50, 15)?.text;
    check_rows(&preview, &["LAN", "Reconnects 17"])?;
    for field in ["price changed", "142.5 req/s", "128/128", "12 bits"] {
        ensure!(!preview.contains(field), "{preview}");
    }
    ensure!(user.key('z').is_none());
    let tall = user.screen(50, 36)?.text;
    ensure!(!tall.contains("SQLite") && !tall.contains("Idle"), "{tall}");
    Ok(())
}

#[test]
fn compact_counts_do_not_lose_trailing_digits() -> Result<()> {
    let mut user = coordinator();
    user.snapshot.queued = 222_222;
    user.snapshot.errors = 11_111;
    user.snapshot.conflicts = 333_333;
    user.snapshot.http.base_quotes = 1234;
    user.snapshot.http.other_quotes = 5678;
    let text = user.screen(78, 33)?.text;
    ensure!(text.contains("Base 1234  Other 5678"), "{text}");
    ensure!(
        !text.contains("Conf 3") || text.contains("Conf 333333"),
        "{text}"
    );
    Ok(())
}

#[test]
fn worker_cannot_open_coordinator_http_diagnostics() -> Result<()> {
    let mut user = coordinator();
    ensure!(user.key('4').is_none());
    user.snapshot.coordinator = false;
    user.state.sync(&user.snapshot);
    ensure!(user.key('4').is_none());
    ensure!(user.key('z').is_none());
    let text = user.screen(80, 24)?.text;
    ensure!(
        text.contains("Worker") && !text.contains("GET price") && !text.contains("price changed"),
        "{text}"
    );
    Ok(())
}
