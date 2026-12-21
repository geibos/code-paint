use core::{
    future::poll_fn,
    pin::pin,
    sync::atomic::{AtomicBool, Ordering},
};
use std::sync::{Arc, Mutex, MutexGuard};

pub(super) type BlockFlag = Arc<AtomicBool>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Denied {
    Resync,
    Stopped,
}

type Permission = Mutex<Option<Denied>>;
type Permit<'guard> = MutexGuard<'guard, Option<Denied>>;

#[derive(Clone, Default)]
pub(super) struct Gate(Arc<Permission>);

impl Gate {
    pub(super) fn stop(&self) {
        if let Ok(mut permission) = self.0.lock() {
            *permission = Some(Denied::Stopped);
        }
    }

    pub(super) fn suspend(&self) {
        if let Ok(mut permission) = self.0.lock()
            && permission.is_none()
        {
            *permission = Some(Denied::Resync);
        }
    }

    pub(super) fn resume(&mut self) {
        // A task submitted against an older snapshot must never start against a
        // new one. Only freshly revalidated tasks may acquire the new gate.
        if self
            .0
            .lock()
            .is_ok_and(|state| *state == Some(Denied::Resync))
        {
            *self = Self::default();
        }
    }

    fn permit(&self, flag: Option<&AtomicBool>) -> Result<Permit<'_>, Denied> {
        let permission = self.0.lock().map_err(|_poisoned| Denied::Stopped)?;
        if flag.is_some_and(|state| state.load(Ordering::Acquire)) {
            return Err(Denied::Stopped);
        }
        if let Some(reason) = *permission {
            return Err(reason);
        }
        Ok(permission)
    }

    // Serialize Stop with the first poll only. After handoff a POST may already be on the
    // wire: keep polling for its receipt, never cancel or infer failure from a later Stop.
    pub(super) async fn start<SendRequest: Future>(
        &self,
        blocked: Option<BlockFlag>,
        request: SendRequest,
    ) -> Result<SendRequest::Output, Denied> {
        let mut pinned = pin!(request);
        let mut started = false;
        poll_fn(|context| {
            if started {
                return pinned.as_mut().poll(context).map(Ok);
            }
            let permission = self.permit(blocked.as_deref())?;
            started = true;
            let first = pinned.as_mut().poll(context);
            drop(permission);
            first.map(Ok)
        })
        .await
    }
}
