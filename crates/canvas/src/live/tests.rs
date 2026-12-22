use super::{Conflict, Notify, conflict};
use core::{future::pending, pin::pin, task::Poll};
use futures_util::poll;

mod transport;

#[tokio::test]
async fn stop_releases_a_conflict_already_waiting_for_its_body() {
    let stop = Notify::new();
    let mut details = pin!(conflict(pending(), stop.notified()));
    assert!(poll!(&mut details).is_pending(), "diagnostics not started");
    stop.notify_waiters();
    assert_eq!(
        poll!(details),
        Poll::Ready(Conflict::default()),
        "known refusal still waiting on the body"
    );
}
