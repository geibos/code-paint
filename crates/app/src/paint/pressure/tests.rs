use super::{Demand, PriceWindow};
use model::Challenge;
use std::time::{Duration, Instant};

const PRICE: Challenge = Challenge {
    epoch: [0; 16],
    bits: 8,
    kib: 1024,
};

fn complete(window: &mut PriceWindow, count: usize, millis: u64) {
    for _ in 0..count {
        window.completed(
            next(window.since),
            Duration::from_millis(millis),
            &Ok(PRICE),
        );
    }
}

fn next(start: Instant) -> Instant {
    start
        .checked_add(Duration::from_secs(1))
        .expect("one interval")
}

#[test]
fn sustained_http_pressure_grows_as_long_as_throughput_improves() {
    let mut window = PriceWindow::default();
    let mut now = Instant::now();
    window.observe(now, Demand::Starved);
    for (requests, expected) in [(160, 32), (320, 64), (640, 128), (1280, 128)] {
        complete(&mut window, requests, 100);
        now = next(now);
        window.observe(now, Demand::Starved);
        assert_eq!(window.limit(), expected, "respond to constrained GETs");
        assert!(window.pressure() > 0.99, "saturated interval");
    }
}

#[test]
fn rollback_if_more_in_flight_only_increases_latency() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 32, "test the next step");
    complete(&mut window, 160, 200);
    window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "no improvement");
    complete(&mut window, 160, 100);
    window.observe(next(next(next(now))), Demand::Starved);
    assert_eq!(window.limit(), 16, "no immediate oscillation");
}

#[test]
fn distinguish_scheduler_stalls_from_real_http_saturation() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    complete(&mut window, 500, 1);
    window.observe(next(now), Demand::Satisfied);
    assert_eq!(window.limit(), 16, "slow dispatch, fast HTTP");
    complete(&mut window, 160, 100);
    window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "no shortage during previous interval");
}

#[test]
fn price_errors_reduce_the_window_even_while_workers_are_hungry() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    window.observe(next(now), Demand::Starved);
    complete(&mut window, 320, 100);
    window.completed(
        next(window.since),
        Duration::from_millis(200),
        &Err(anyhow::anyhow!("timeout")),
    );
    window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "back off on failure");
}

#[test]
fn rejected_publications_prevent_probe_growth() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    window.rejected();
    window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 16, "downstream rejection");
}

#[test]
fn late_responses_do_not_charge_a_previous_interval_or_end_a_probe_early() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    for _ in 0..16 {
        window.completed(now, Duration::from_millis(1_500), &Ok(PRICE));
    }
    window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 16, "no service during this interval");
    complete(&mut window, 160, 100);
    window.observe(next(next(now)), Demand::Starved);
    window.observe(next(window.since), Demand::Starved);
    assert_eq!(window.limit(), 32, "no fresh completions yet");
    complete(&mut window, 160, 200);
    window.observe(next(window.since), Demand::Starved);
    assert_eq!(
        window.limit(),
        16,
        "no improvement after completed requests"
    );
}

#[test]
fn an_interrupted_interval_does_not_turn_sync_into_price_pressure() {
    let mut window = PriceWindow::default();
    window.observe(Instant::now(), Demand::Starved);
    complete(&mut window, 160, 100);
    window.suspend();
    window.observe(next(Instant::now()), Demand::Satisfied);
    assert!(window.pressure() < 0.001, "no demand while blocked");
    assert_eq!(window.limit(), 16, "discard the old probe");
}

#[test]
fn a_lull_releases_surplus_get_capacity() {
    let mut window = PriceWindow::default();
    let mut now = Instant::now();
    window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    now = next(now);
    window.observe(now, Demand::Satisfied);
    assert_eq!(window.limit(), 32, "larger window under pressure");
    for _ in 0..5 {
        now = next(now);
        window.observe(now, Demand::Satisfied);
    }
    assert_eq!(window.limit(), 16, "low demand");
}

#[test]
fn measure_time_not_number_of_scheduler_wakeups() {
    let mut window = PriceWindow::default();
    let now = Instant::now();
    window.observe(now, Demand::Starved);
    for _ in 0..500 {
        window.observe(now, Demand::Starved);
    }
    let later = now.checked_add(Duration::from_millis(100)).expect("later");
    window.observe(later, Demand::Satisfied);
    complete(&mut window, 160, 100);
    window.observe(next(now), Demand::Satisfied);
    assert!(
        (window.pressure() - 0.1).abs() < 0.001,
        "100 ms of a second"
    );
    assert_eq!(
        window.limit(),
        16,
        "a brief burst must not inflate pressure"
    );
}
