use anyhow::{Result, ensure};
use model::{HttpStats, Phase, RequestStats, Stage, StatusCounts};

use super::{Operator, loaded_cluster, running};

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
    snapshot.http = HttpStats {
        pricing: pricing(),
        publish: publish(),
        config: RequestStats::default(),
        board: board(),
        base_quotes: 400,
        other_quotes: 56,
        last_problem: "POST 409 price changed".into(),
        conflict_bits: Some(12),
        pricing_pressure: 0.375,
    };
    snapshot.http.config.slots = Stage { used: 1, limit: 1 };
    user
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
        let rows: Vec<_> = text
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect();
        for field in EXPECTED {
            ensure!(
                rows.iter().any(|row| row.contains(field)),
                "missing {field}: {text}"
            );
        }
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
    ensure!(
        preview.contains("LAN") && preview.contains("Reconnects 17"),
        "{preview}"
    );
    for field in ["price changed", "142.5 req/s", "128/128", "12 bits"] {
        ensure!(!preview.contains(field), "{preview}");
    }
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
