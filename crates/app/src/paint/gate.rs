use core::{
    future::poll_fn,
    pin::pin,
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};
use std::sync::{Arc, Mutex};

pub(super) type BlockFlag = Arc<AtomicBool>;

#[derive(Clone, Default)]
pub(super) struct Gate(Arc<Mutex<bool>>);

impl Gate {
    pub(super) fn stop(&self) {
        if let Ok(mut stopped) = self.0.lock() {
            *stopped = true;
        }
    }

    fn blocked(flag: Option<&AtomicBool>) -> bool {
        flag.is_some_and(|state| state.load(Ordering::Acquire))
    }

    // Serialize Stop with the first poll only. After handoff a POST may already be on the
    // wire: keep polling for its receipt, never cancel or infer failure from a later Stop.
    pub(super) async fn start<SendRequest: Future>(
        &self,
        blocked: Option<BlockFlag>,
        request: SendRequest,
    ) -> Option<SendRequest::Output> {
        let mut pinned = pin!(request);
        let mut started = false;
        poll_fn(|context| {
            if started {
                return pinned.as_mut().poll(context).map(Some);
            }
            let Ok(stopped) = self.0.lock() else {
                return Poll::Ready(None);
            };
            if *stopped || Self::blocked(blocked.as_deref()) {
                return Poll::Ready(None);
            }
            started = true;
            pinned.as_mut().poll(context).map(Some)
        })
        .await
    }
}
