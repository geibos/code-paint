use super::{Demand, HttpWindow};
use engine::HttpOutcome;
use std::time::{Duration, Instant};

mod events;

fn prices() -> HttpWindow {
    HttpWindow::new(16, 1024)
}

fn complete(window: &mut HttpWindow, count: usize, millis: u64) {
    for _ in 0..count {
        window.completed(
            next(window.since),
            Duration::from_millis(millis),
            HttpOutcome::Success,
        );
    }
}

fn next(start: Instant) -> Instant {
    start
        .checked_add(Duration::from_secs(1))
        .expect("one interval")
}

#[test]
fn live_start_respects_socket_budget_and_can_back_off_below_start() {
    for (ceiling, initial, reduced) in [(8, 8, 8), (180, 180, 90), (1024, 256, 128)] {
        let mut window = HttpWindow::new(64, ceiling);
        window.start_live();
        assert_eq!(window.limit(), initial, "respect the descriptor budget");
        let fault = next(window.since);
        fail_transport(&mut window, fault);
        assert_eq!(window.limit(), reduced, "startup must not raise the floor");
    }
}

#[test]
fn sustained_http_pressure_grows_as_long_as_throughput_improves() {
    let mut window = prices();
    let mut now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    for expected in [32, 64, 128, 256, 512, 1024, 1024] {
        let requests = window.limit() * 10;
        complete(&mut window, requests, 100);
        now = next(now);
        let _ = window.observe(now, Demand::Starved);
        assert_eq!(window.limit(), expected, "respond to constrained GETs");
        assert!(window.pressure() > 0.99, "saturated interval");
    }
}

#[test]
fn sustained_accepted_posts_can_fill_the_entire_http_budget() {
    let mut posts = HttpWindow::new(64, 1024);
    let _ = posts.observe(posts.since, Demand::Starved);
    for expected in [128, 256, 512, 1024, 1024] {
        let calls = posts.limit() * 5;
        complete(&mut posts, calls, 200);
        let _ = posts.observe(next(posts.since), Demand::Starved);
        assert_eq!(posts.limit(), expected, "backlog and confirmed POSTs");
    }
    posts.completed(
        next(posts.since),
        Duration::from_millis(20),
        HttpOutcome::Status(429),
    );
    let _ = posts.observe(next(posts.since), Demand::Starved);
    assert_eq!(posts.limit(), 512, "a refusal is never a throughput gain");
}

#[test]
fn partial_probe_returns_to_proven_limit_instead_of_halving_the_socket_budget() {
    let mut posts = HttpWindow::new(64, 90);
    let _ = posts.observe(posts.since, Demand::Starved);
    complete(&mut posts, 320, 200);
    let _ = posts.observe(next(posts.since), Demand::Starved);
    assert_eq!(posts.limit(), 90, "descriptor ceiling");
    complete(&mut posts, 320, 280);
    let _ = posts.observe(next(posts.since), Demand::Starved);
    assert_eq!(posts.limit(), 64, "back to last good rate");
}

#[test]
fn lack_of_demand_is_not_a_reason_to_open_more_sockets() {
    let mut posts = HttpWindow::new(64, 1024);
    complete(&mut posts, 320, 200);
    let _ = posts.observe(next(posts.since), Demand::Satisfied);
    assert_eq!(posts.limit(), 64, "no queue of results");
}

#[test]
fn rollback_if_more_in_flight_only_increases_latency() {
    let mut window = prices();
    let now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    let _ = window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 32, "test the next step");
    complete(&mut window, 160, 200);
    let _ = window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "no improvement");
    complete(&mut window, 160, 100);
    let _ = window.observe(next(next(next(now))), Demand::Starved);
    assert_eq!(window.limit(), 16, "no immediate oscillation");
}

#[test]
fn inflated_service_caps_a_faster_probe_until_the_gain_is_confirmed() {
    let mut window = prices();
    let _ = window.observe(window.since, Demand::Starved);
    complete(&mut window, 160, 100);
    let _ = window.observe(next(window.since), Demand::Starved);
    for _ in 0..2 {
        complete(&mut window, 192, 160);
        let _ = window.observe(next(window.since), Demand::Starved);
        assert_eq!(window.limit(), 32, "+20% throughput, +60% latency");
    }
    let _ = window.suspend();
    let _ = window.observe(window.since, Demand::Starved);
    complete(&mut window, 160, 200);
    let _ = window.observe(next(window.since), Demand::Starved);
    assert_eq!(window.limit(), 16, "sync cannot erase the pre-probe rate");
}

#[test]
fn latency_uses_full_http_service_but_a_recovered_probe_can_grow() {
    let mut window = prices();
    let _ = window.observe(window.since, Demand::Starved);
    complete(&mut window, 120, 100);
    let _ = window.observe(next(window.since), Demand::Starved);
    let early = window
        .since
        .checked_add(Duration::from_millis(50))
        .expect("early");
    for _ in 0..4 {
        window.completed(early, Duration::from_millis(2_500), HttpOutcome::Success);
    }
    complete(&mut window, 200, 120);
    let _ = window.observe(next(window.since), Demand::Starved);
    assert_eq!(window.limit(), 32, "carryover calls took more than 50 ms");
    complete(&mut window, 320, 100);
    let _ = window.observe(next(window.since), Demand::Starved);
    assert_eq!(window.limit(), 64, "faster service restored");
}

#[test]
fn distinguish_scheduler_stalls_from_real_http_saturation() {
    let mut window = prices();
    let now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    complete(&mut window, 500, 1);
    let _ = window.observe(next(now), Demand::Satisfied);
    assert_eq!(window.limit(), 16, "slow dispatch, fast HTTP");
    complete(&mut window, 160, 100);
    let _ = window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "no shortage during previous interval");
}

#[test]
fn price_errors_reduce_the_window_even_while_workers_are_hungry() {
    let mut window = prices();
    let now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    let _ = window.observe(next(now), Demand::Starved);
    complete(&mut window, 320, 100);
    fail_transport(&mut window, next(next(now)));
    let _ = window.observe(next(next(now)), Demand::Starved);
    assert_eq!(window.limit(), 16, "back off on failure");
}

fn full_window() -> HttpWindow {
    let mut window = prices();
    let _ = window.observe(window.since, Demand::Starved);
    for count in [160, 320, 640, 1_280, 2_560, 5_120] {
        complete(&mut window, count, 100);
        let _ = window.observe(next(window.since), Demand::Starved);
    }
    assert_eq!(window.limit(), 1024, "healthy service before failure");
    window
}

fn fail_transport(window: &mut HttpWindow, now: Instant) {
    window.completed(now, Duration::from_secs(3), HttpOutcome::Failed);
    let _ = window.transport_fault(now, "reset");
}

#[test]
fn simultaneous_transport_errors_apply_one_immediate_cut_even_across_sync() {
    let mut window = full_window();
    let start = next(window.since);
    for millis in 0..56 {
        let now = start
            .checked_add(Duration::from_millis(millis))
            .expect("burst");
        fail_transport(&mut window, now);
        assert_eq!(window.limit(), 512, "one reduction for the entire burst");
        let _ = window.suspend();
    }
    fail_transport(&mut window, next(next(start)));
    assert_eq!(window.limit(), 256, "a later outage still reduces capacity");
}

#[test]
fn transport_failure_is_not_charged_again_on_a_busy_interval() {
    let mut window = full_window();
    let fault = next(window.since);
    fail_transport(&mut window, fault);
    let _ = window.observe(fault, Demand::Starved);
    complete(&mut window, 5_120, 100);
    let _ = window.observe(next(fault), Demand::Starved);
    assert_eq!(window.limit(), 512, "no second cut or instant regrowth");
}

#[test]
fn rejected_publications_prevent_probe_growth() {
    let mut window = prices();
    let now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    window.downstream_refused(503);
    let _ = window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 16, "downstream rejection");
}

#[test]
fn late_responses_do_not_charge_a_previous_interval_or_end_a_probe_early() {
    let mut window = prices();
    let now = window.since;
    let _ = window.observe(now, Demand::Starved);
    for _ in 0..16 {
        window.completed(now, Duration::from_millis(1_500), HttpOutcome::Success);
    }
    let _ = window.observe(next(now), Demand::Starved);
    assert_eq!(window.limit(), 16, "no service during this interval");
    complete(&mut window, 320, 100);
    let _ = window.observe(next(next(now)), Demand::Starved);
    let probe = window.since;
    let _ = window.observe(next(probe), Demand::Starved);
    assert_eq!(window.limit(), 32, "no fresh completions yet");
    complete(&mut window, 320, 200);
    let _ = window.observe(next(next(probe)), Demand::Starved);
    assert_eq!(
        window.limit(),
        16,
        "no improvement after completed requests"
    );
}

#[test]
fn slow_saturated_calls_accumulate_across_seconds() {
    let mut window = HttpWindow::new(60, 1024);
    let mut now = window.since;
    let _ = window.observe(now, Demand::Starved);
    for _ in 0..5 {
        now = next(now);
        for _ in 0..40 {
            window.completed(now, Duration::from_millis(1_500), HttpOutcome::Success);
        }
        let _ = window.observe(now, Demand::Starved);
    }
    assert_eq!(
        window.limit(),
        120,
        "one second alone never had 60 completions"
    );
}

#[test]
fn sync_cannot_discard_an_observed_refusal() {
    let mut window = prices();
    let _ = window.observe(window.since, Demand::Starved);
    complete(&mut window, 160, 100);
    let _ = window.observe(next(window.since), Demand::Starved);
    assert_eq!(window.limit(), 32, "probe in progress");
    window.downstream_refused(503);
    let _ = window.suspend();
    let _ = window.suspend();
    assert_eq!(window.limit(), 16, "one penalty across the entire sync");
}

#[test]
fn an_interrupted_interval_does_not_turn_sync_into_price_pressure() {
    let mut window = prices();
    let _ = window.observe(Instant::now(), Demand::Starved);
    complete(&mut window, 160, 100);
    let _ = window.suspend();
    let _ = window.observe(next(Instant::now()), Demand::Satisfied);
    assert!(window.pressure() < 0.001, "no demand while blocked");
    assert_eq!(window.limit(), 16, "discard the old probe");
}

#[test]
fn a_lull_releases_surplus_get_capacity() {
    let mut window = prices();
    let mut now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    complete(&mut window, 160, 100);
    now = next(now);
    let _ = window.observe(now, Demand::Satisfied);
    assert_eq!(window.limit(), 32, "larger window under pressure");
    for _ in 0..5 {
        now = next(now);
        let _ = window.observe(now, Demand::Satisfied);
    }
    assert_eq!(window.limit(), 16, "low demand");
}

#[test]
fn measure_time_not_number_of_scheduler_wakeups() {
    let mut window = prices();
    let now = Instant::now();
    let _ = window.observe(now, Demand::Starved);
    for _ in 0..500 {
        let _ = window.observe(now, Demand::Starved);
    }
    let later = now.checked_add(Duration::from_millis(100)).expect("later");
    let _ = window.observe(later, Demand::Satisfied);
    complete(&mut window, 160, 100);
    let _ = window.observe(next(now), Demand::Satisfied);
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
