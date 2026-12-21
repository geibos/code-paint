//! Keep idle sleep disabled during work, without changing display or power settings.
use anyhow::Result;
#[cfg(target_os = "macos")]
use keepawake::{Builder, KeepAwake};
use model::Phase;
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    task,
    time::timeout,
};
#[cfg(target_os = "linux")]
use zbus::{Connection, wire::OwnedFd};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Demand {
    Hold,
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
const RETRY_DELAY: Duration = Duration::from_secs(5);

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

async fn wait_for_hold(demand: &mut watch::Receiver<Demand>) -> bool {
    // wait_for can still match the last Hold after the sender has gone.
    demand
        .wait_for(|state| *state == Demand::Hold)
        .await
        .is_ok()
        && demand.has_changed().is_ok()
}

// A single owner serializes slow OS requests. If a pause arrives while acquiring,
// wait_for sees the latest demand before retaining the assertion.
async fn manage<Guard>(
    mut demand: watch::Receiver<Demand>,
    warnings: mpsc::Sender<String>,
    mut request: impl AsyncFnMut() -> Result<Guard>,
) {
    let mut retrying = false;
    while wait_for_hold(&mut demand).await {
        match request().await {
            Ok(_guard) => {
                let _ = demand.wait_for(|state| *state == Demand::Release).await;
                retrying = false;
            }
            Err(reason) => {
                if !retrying && matches!(demand.has_changed(), Ok(false)) {
                    let warning = format!("Idle sleep protection unavailable: {reason}");
                    let _ = warnings.try_send(warning);
                }
                retrying = timeout(RETRY_DELAY, demand.changed()).await.is_err();
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Inhibitor {
    control: Option<watch::Sender<Demand>>,
    warnings: Option<mpsc::Receiver<String>>,
}

impl Inhibitor {
    fn start(&mut self) {
        let (control, commands) = watch::channel(Demand::Release);
        let (sender, warnings) = mpsc::channel(1);
        self.warnings = Some(warnings);
        self.control = Some(control);
        // Detached by design: dropping the sole sender shuts down the owner.
        let _owner = task::spawn(manage(commands, sender, acquire));
    }

    pub(crate) fn release(&mut self) {
        let _ = self.update(Demand::Release);
    }

    pub(crate) fn update(&mut self, demand: Demand) -> Option<String> {
        if demand == Demand::Hold && self.control.is_none() {
            self.start();
        }
        let control = self.control.as_ref()?;
        if *control.borrow() != demand {
            let _ = control.send_replace(demand);
        }
        self.warnings.as_mut()?.try_recv().ok()
    }
}
