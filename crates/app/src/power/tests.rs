use super::{Demand, Inhibitor, hold, manage, session};
use anyhow::{Result, anyhow};
use model::{Phase, Snapshot};
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{self, JoinHandle},
    time::timeout,
};

#[test]
fn a_worker_waiting_for_reconnection_keeps_its_session_awake() {
    let mut worker = Snapshot::default();
    for phase in [
        Phase::Idle,
        Phase::Calibrating,
        Phase::Running,
        Phase::Conflict,
    ] {
        worker.phase = phase;
        assert_eq!(session(&worker), Demand::Hold, "keep worker available");
    }
    worker.coordinator = true;
    worker.phase = Phase::Idle;
    assert_eq!(session(&worker), Demand::Release, "idle coordinator");
}

#[test]
fn stop_and_idle_release_power_lock() {
    for phase in [
        Phase::Idle,
        Phase::Preparing,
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

// Dropping the sender releases the simulated OS assertion.
type Guard = oneshot::Sender<()>;
type Request = oneshot::Sender<Result<Guard>>;

struct System {
    power: Inhibitor,
    requests: mpsc::Receiver<Request>,
    owner: JoinHandle<()>,
}

impl System {
    fn new() -> Self {
        let (control, commands) = watch::channel(Demand::Release);
        let (sender, warnings) = mpsc::channel(1);
        let (incoming, requests) = mpsc::channel(1);
        let (announcer, held) = watch::channel(false);
        let owner = task::spawn(manage(commands, sender, announcer, async move || {
            let (reply, response) = oneshot::channel();
            incoming.try_send(reply).unwrap();
            response.await.unwrap()
        }));
        let power = Inhibitor {
            control: Some(control),
            warnings: Some(warnings),
            held: Some(held),
        };
        Self {
            power,
            requests,
            owner,
        }
    }

    async fn request_within(&mut self, seconds: u64) -> Request {
        timeout(Duration::from_secs(seconds), self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn request(&mut self) -> Request {
        self.request_within(1).await
    }

    async fn quiet_for(&mut self, seconds: u64) {
        assert!(
            timeout(Duration::from_secs(seconds), self.requests.recv())
                .await
                .is_err(),
            "unexpected acquisition during a quiet period"
        );
    }

    async fn quit(self) {
        drop(self.power);
        timeout(Duration::from_secs(1), self.owner)
            .await
            .unwrap()
            .unwrap();
    }
}

fn grant(request: Request) -> oneshot::Receiver<()> {
    let (guard, released) = oneshot::channel();
    request.send(Ok(guard)).unwrap();
    released
}

async fn still_held(released: &mut oneshot::Receiver<()>) {
    assert!(
        timeout(Duration::from_secs(30), released).await.is_err(),
        "the same OS assertion must stay held through long waits"
    );
}

async fn assert_released(released: oneshot::Receiver<()>) {
    assert!(
        timeout(Duration::from_secs(1), released)
            .await
            .unwrap()
            .is_err(),
        "the OS assertion must be dropped"
    );
}

#[tokio::test(start_paused = true)]
async fn long_gaps_keep_the_guard_until_pause_or_idle() {
    let mut system = System::new();
    for end in [Phase::Paused, Phase::Idle] {
        let _ = system.power.update(hold(Phase::Running));
        let request = system.request().await;
        assert!(!system.power.held(), "request alone is not a grant");
        let mut released = grant(request);
        still_held(&mut released).await;
        assert!(system.power.held(), "granted");
        let _ = system.power.update(hold(Phase::Running));
        still_held(&mut released).await;
        let _ = system.power.update(hold(end));
        assert_released(released).await;
    }
    assert!(!system.power.held(), "no stale indicator");
    system.quit().await;
}

#[tokio::test(start_paused = true)]
async fn cancellation_and_restart_during_acquisition_follow_latest_demand() {
    let mut system = System::new();
    let _ = system.power.update(hold(Phase::Running));
    let pending = system.request().await;
    let _ = system.power.update(Demand::Release);
    assert_released(grant(pending)).await;

    let _ = system.power.update(hold(Phase::Calibrating));
    let restarting = system.request().await;
    let _ = system.power.update(Demand::Release);
    let _ = system.power.update(hold(Phase::Running));
    let mut released = grant(restarting);
    still_held(&mut released).await;
    system.quit().await;
    assert_released(released).await;
}

#[tokio::test(start_paused = true)]
async fn denial_retries_without_new_demand_and_warns_only_once() {
    let mut system = System::new();
    let _ = system.power.update(Demand::Hold);
    let mut attempt = system.request().await;
    for warn in [true, false] {
        attempt.send(Err(anyhow!("denied"))).unwrap();
        system.quiet_for(2).await;
        attempt = system.request_within(30).await;
        assert_eq!(
            system.power.update(Demand::Hold).is_some(),
            warn,
            "warn once per outage"
        );
    }
    let mut released = grant(attempt);
    still_held(&mut released).await;
    system.quit().await;
    assert_released(released).await;
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_retry_even_when_demand_returns_quickly() {
    let mut system = System::new();
    let _ = system.power.update(Demand::Hold);
    system.request().await.send(Err(anyhow!("denied"))).unwrap();
    system.quiet_for(1).await;
    let _ = system.power.update(Demand::Release);
    let _ = system.power.update(Demand::Hold);
    system.request().await.send(Err(anyhow!("denied"))).unwrap();
    let _ = system.power.update(Demand::Release);
    system.quiet_for(30).await;
    assert!(
        system.power.update(Demand::Release).is_none(),
        "a failure that arrives after cancellation must not warn"
    );
    system.quit().await;
}

#[tokio::test(start_paused = true)]
async fn quit_interrupts_backoff_with_a_final_hold() {
    let mut system = System::new();
    let _ = system.power.update(Demand::Hold);
    system.request().await.send(Err(anyhow!("denied"))).unwrap();
    system.quiet_for(1).await;
    system.quit().await;
}
