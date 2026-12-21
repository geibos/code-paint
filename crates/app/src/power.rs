//! Keep idle sleep disabled during work, without changing display or power settings.
use anyhow::Result;
#[cfg(target_os = "macos")]
use keepawake::{Builder, KeepAwake};
use model::Phase;
use std::time::{Duration, Instant};
use tokio::{
    sync::{mpsc, watch},
    task,
};
#[cfg(target_os = "linux")]
use zbus::{Connection, wire::OwnedFd};

#[cfg(test)]
mod tests;

const WORKER_GRACE: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Demand {
    Hold,
    BetweenBatches,
    Release,
}

pub(crate) const fn hold(phase: Phase) -> Demand {
    match phase {
        Phase::Running | Phase::Calibrating => Demand::Hold,
        Phase::Preparing
        | Phase::Ready
        | Phase::Idle
        | Phase::Finished
        | Phase::Stopped
        | Phase::Conflict
        | Phase::Paused => Demand::Release,
    }
}

const REASON: &str = "code-paint: active canvas job";

#[cfg(target_os = "macos")]
pub(crate) async fn acquire() -> Result<KeepAwake> {
    Ok(task::spawn_blocking(|| {
        Builder::default()
            .idle(true)
            .app_name("code-paint")
            .reason(REASON)
            .create()
    })
    .await??)
}

#[cfg(target_os = "linux")]
pub(crate) async fn acquire() -> Result<OwnedFd> {
    use tokio::time::timeout;
    let request = async {
        let system = Connection::system().await?;
        let response = system
            .call_method(
                Some("org.freedesktop.login1"),
                "/org/freedesktop/login1",
                Some("org.freedesktop.login1.Manager"),
                "Inhibit",
                &("idle", "code-paint", REASON, "block"),
            )
            .await?;
        Ok(response.body().deserialize::<OwnedFd>()?)
    };
    timeout(Duration::from_secs(3), request).await?
}

// A single owner serializes slow OS requests. If a pause arrives while acquiring,
// wait_for sees the latest demand before retaining the assertion.
async fn manage(mut demand: watch::Receiver<Demand>, warnings: mpsc::Sender<String>) {
    while demand.changed().await.is_ok() {
        if *demand.borrow_and_update() != Demand::Hold {
            continue;
        }
        match acquire().await {
            Ok(_guard) => {
                let _ = demand.wait_for(|state| *state == Demand::Release).await;
            }
            Err(reason) => {
                let _ = warnings.try_send(format!("Idle sleep protection unavailable: {reason}"));
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Inhibitor {
    active: Option<Instant>,
    control: Option<watch::Sender<Demand>>,
    warnings: Option<mpsc::Receiver<String>>,
}

impl Inhibitor {
    fn start(&mut self) {
        if self.control.is_none() {
            let (control, commands) = watch::channel(Demand::Release);
            let (sender, warnings) = mpsc::channel(1);
            self.warnings = Some(warnings);
            self.control = Some(control);
            let _owner = task::spawn(manage(commands, sender));
        }
        if let Some(control) = &self.control {
            let _ = control.send_replace(Demand::Hold);
        }
    }

    pub(crate) fn release(&mut self) {
        if self.active.take().is_some()
            && let Some(control) = &self.control
        {
            let _ = control.send_replace(Demand::Release);
        }
    }

    pub(crate) fn update(&mut self, demand: Demand) -> Option<String> {
        let in_grace = self
            .active
            .is_some_and(|last| last.elapsed() < WORKER_GRACE);
        match demand {
            Demand::Hold => {
                if self.active.replace(Instant::now()).is_none() {
                    self.start();
                }
            }
            Demand::BetweenBatches if in_grace => (),
            Demand::BetweenBatches | Demand::Release => self.release(),
        }
        self.warnings.as_mut()?.try_recv().ok()
    }
}
