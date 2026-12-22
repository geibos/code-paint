use super::{Demand, HttpOutcome, Instant, complete, next, prices};
use crate::paint::pressure::{Decision, Reason};
use core::time::Duration;

#[test]
fn probes_distinguish_real_saturation_from_a_failed_gain() {
    let mut window = prices();
    let _ = window.observe(window.since, Demand::Starved);
    complete(&mut window, 160, 100);
    let probe = window.observe(next(window.since), Demand::Starved);
    assert!(
        matches!(probe, Decision::Changed(16, 32, Reason::Saturated)),
        "no growth event"
    );
    complete(&mut window, 160, 200);
    let rollback = window.observe(next(window.since), Demand::Starved);
    assert!(
        matches!(rollback, Decision::Changed(32, 16, Reason::NoGain(..))),
        "not a transport failure"
    );
}

#[test]
fn sparse_service_and_no_demand_have_distinct_causes() {
    let mut window = prices();
    window.start_live();
    let _ = window.observe(window.since, Demand::Starved);
    let later = window
        .since
        .checked_add(Duration::from_secs(21))
        .expect("later");
    let gap = window.observe(later, Demand::Satisfied);
    assert!(
        matches!(gap, Decision::Changed(256, 128, Reason::Sparse)),
        "busy but silent"
    );
    for _ in 0..4 {
        let _ = window.observe(next(window.since), Demand::Satisfied);
    }
    let idle = window.observe(next(window.since), Demand::Satisfied);
    assert!(
        matches!(idle, Decision::Changed(128, 64, Reason::Idle)),
        "five idle intervals"
    );
}

#[test]
fn a_suspended_refusal_keeps_the_http_code_and_does_not_repeat() {
    let mut window = prices();
    window.start_live();
    window.completed(Instant::now(), Duration::ZERO, HttpOutcome::Status(503));
    let cut = window.suspend();
    assert!(
        matches!(cut, Decision::Changed(256, 128, Reason::Status(503))),
        "lost HTTP status"
    );
    assert!(
        matches!(window.suspend(), Decision::Hold),
        "duplicate change"
    );
}
