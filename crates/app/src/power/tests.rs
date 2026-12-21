use super::{Demand, Inhibitor, hold};
use model::Phase;
use std::time::Instant;
use tokio::sync::watch;

#[test]
fn stop_and_idle_release_power_lock() {
    for phase in [
        Phase::Idle,
        Phase::Stopped,
        Phase::Finished,
        Phase::Conflict,
        Phase::Paused,
        Phase::Ready,
    ] {
        assert_eq!(
            hold(phase),
            Demand::Release,
            "no background power lock at {phase:?}"
        );
    }
}

#[test]
fn computation_inhibits_automatic_sleep() {
    for active in [Phase::Running, Phase::Calibrating] {
        assert_eq!(
            hold(active),
            Demand::Hold,
            "protect active work at {active:?}"
        );
    }
}

#[test]
fn worker_does_not_churn_the_guard_between_batches() {
    let (control, commands) = watch::channel(Demand::Hold);
    let mut power = Inhibitor {
        active: Some(Instant::now()),
        control: Some(control),
        warnings: None,
    };
    let _ = power.update(Demand::BetweenBatches);
    assert_eq!(
        *commands.borrow(),
        Demand::Hold,
        "keep the guard through short gaps"
    );
    let _ = power.update(Demand::Release);
    assert_eq!(
        *commands.borrow(),
        Demand::Release,
        "explicit cancellation releases immediately"
    );
}
