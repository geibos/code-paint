//! Blocking compute stays off Tokio's network and terminal threads.
pub(crate) mod worker_bench;

use anyhow::{Context as _, Result};
use compute::{Execution, Progress};
use model::{BatchKey, Profile, WINDOW, Work};
use std::{
    collections::VecDeque,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

// A cancelled window may still be returning when its replacement arrives.
// Keep one extra position for calibration, even after a cancellation burst.
const SUBMITTED: usize = WINDOW * 2;
const CAPACITY: usize = SUBMITTED + 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub cpu: u64,
    pub gpu: u64,
    pub units: u64,
    pub active: Duration,
}

impl Counters {
    fn include(&mut self, flight: &Flight, now: Instant) {
        let (cpu, gpu, units) = flight.progress.counts();
        self.cpu = self.cpu.saturating_add(cpu);
        self.gpu = self.gpu.saturating_add(gpu);
        self.units = self.units.saturating_add(units);
        self.active = self.active.saturating_add(flight.elapsed(now));
    }
}

pub(crate) enum Completion {
    Calibrated(Result<Profile>),
    Computed {
        key: Arc<AtomicBool>,
        batch: BatchKey,
        run: Result<Execution>,
    },
}

impl Completion {
    // A successful CPU batch does not clear a previous GPU failure.
    fn gpu_policy_change(&self) -> Option<bool> {
        match self {
            Self::Calibrated(probe) => Some(probe.as_ref().is_ok_and(|profile| profile.gpu)),
            Self::Computed {
                run: Ok(report), ..
            } if report.warning.is_some() => Some(false),
            Self::Computed { .. } => None,
        }
    }
}

struct Calibration {
    threads: Option<usize>,
    allow_gpu: bool,
    cached: Option<Profile>,
}

impl Calibration {
    fn reusable(profile: &Profile) -> bool {
        profile.warning.is_none()
            && (1..=256).contains(&profile.threads)
            && profile.fingerprint == compute::fingerprint()
    }

    fn run(self) -> Result<Profile> {
        if self.allow_gpu
            && self.threads.is_none()
            && let Some(profile) = self.cached
            && Self::reusable(&profile)
        {
            return Ok(profile);
        }
        compute::calibrate(self.threads, self.allow_gpu)
    }
}

struct Batch {
    identity: BatchKey,
    threads: usize,
    gpu: bool,
    work: Vec<Work>,
    until: Instant,
}

struct Flight {
    batch: BatchKey,
    key: Arc<AtomicBool>,
    progress: Progress,
    started: OnceLock<Instant>,
    stopped: OnceLock<Instant>,
    observed_ns: AtomicU64,
}

impl Flight {
    fn new(batch: BatchKey, progress: Progress) -> Self {
        Self {
            batch,
            key: Arc::default(),
            progress,
            started: OnceLock::new(),
            stopped: OnceLock::new(),
            observed_ns: AtomicU64::new(0),
        }
    }

    fn elapsed(&self, now: Instant) -> Duration {
        let Some(&start) = self.started.get() else {
            return Duration::ZERO;
        };
        let end = self.stopped.get().copied().unwrap_or(now).min(now);
        let elapsed = end.saturating_duration_since(start);
        // A sample can race publication of the end timestamp. Never retract
        // already reported active time when the result is retired.
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(
            self.observed_ns
                .fetch_max(nanos, Ordering::Relaxed)
                .max(nanos),
        )
    }

    fn run(&self, batch: &Batch) -> Result<Execution> {
        let start = Instant::now();
        if start >= batch.until {
            self.key.store(true, Ordering::Release);
        }
        if self.key.load(Ordering::Acquire) {
            return Ok(Execution::default());
        }
        let profile = Profile {
            threads: batch.threads,
            gpu: batch.gpu,
            ..Profile::default()
        };
        let _ = self.started.set(start);
        let run = compute::execute(&profile, &batch.work, &self.key, &self.progress);
        let _ = self.stopped.set(Instant::now());
        run
    }
}

enum Request {
    Calibrate(Calibration),
    Compute(Batch, Arc<Flight>),
}

impl Request {
    fn after_device_loss(&mut self) {
        match self {
            Self::Compute(batch, _) => {
                batch.gpu = false;
                batch.threads = batch.threads.max(1);
            }
            // A cached profile predates the failure. Only a new probe can
            // re-enable the accelerator.
            Self::Calibrate(probe) => probe.cached = None,
        }
    }

    fn run(self) -> Completion {
        match self {
            Self::Calibrate(probe) => Completion::Calibrated(probe.run()),
            Self::Compute(batch, flight) => Completion::Computed {
                key: Arc::clone(&flight.key),
                batch: flight.batch,
                run: flight.run(&batch),
            },
        }
    }
}

fn compute_loop(
    receiver: impl IntoIterator<Item = Request>,
    sender: &mpsc::Sender<Completion>,
    mut run: impl FnMut(Request) -> Completion,
) {
    // Each submitted request holds its position through finish()/calibrated().
    // A completion always fits, even if the runtime has not polled any yet.
    let mut gpu_allowed = true;
    for mut request in receiver {
        if sender.is_closed() {
            break;
        }
        if !gpu_allowed {
            request.after_device_loss();
        }
        // Prefetched profiles may be stale before Runtime sees the warning.
        let done = run(request);
        gpu_allowed = done.gpu_policy_change().unwrap_or(gpu_allowed);
        if sender.try_send(done).is_err() {
            break;
        }
    }
}

/// Calibration and every batch must share the thread that owns the GPU context.
#[expect(
    clippy::partial_pub_fields,
    reason = "Runtime selects on completions, not executor internals"
)]
pub(crate) struct Executor {
    pub events: mpsc::Receiver<Completion>,
    requests: Option<SyncSender<Request>>,
    worker: Option<JoinHandle<()>>,
    submitted: Vec<Arc<Flight>>,
    waiting: VecDeque<Batch>,
    totals: Counters,
    calibrating: bool,
    timed: bool,
}

impl Executor {
    pub(crate) fn new() -> Result<Self> {
        let (sender, events) = mpsc::channel(CAPACITY);
        let (requests, receiver) = sync_channel::<Request>(CAPACITY);
        let worker = Builder::new()
            .name("compute".into())
            .spawn(move || compute_loop(receiver, &sender, Request::run))
            .context("Starting compute thread")?;
        Ok(Self {
            events,
            requests: Some(requests),
            worker: Some(worker),
            submitted: Vec::with_capacity(SUBMITTED),
            waiting: VecDeque::new(),
            totals: Counters::default(),
            calibrating: false,
            timed: false,
        })
    }

    fn live(&self) -> impl Iterator<Item = BatchKey> {
        self.submitted
            .iter()
            .filter(|flight| !flight.key.load(Ordering::Acquire))
            .map(|flight| flight.batch)
            .chain(self.waiting.iter().map(|batch| batch.identity))
    }

    pub(crate) fn busy(&self) -> bool {
        self.calibrating || self.live().next().is_some()
    }

    pub(crate) fn counters(&self) -> Counters {
        let now = Instant::now();
        let mut snapshot = self.totals;
        for flight in &self.submitted {
            snapshot.include(flight, now);
        }
        snapshot
    }

    // Only subtract work from the forecast for leases still on this executor.
    // Cumulative H/s also includes withdrawn and retired work.
    pub(crate) fn processed_units(&self, batch: BatchKey) -> u64 {
        self.submitted
            .iter()
            .find(|flight| flight.batch == batch && !flight.key.load(Ordering::Acquire))
            .map_or(0, |flight| flight.progress.counts().2)
    }

    pub(crate) const fn calibrating(&self) -> bool {
        self.calibrating
    }

    fn submit(&self, request: Request) -> bool {
        self.requests
            .as_ref()
            .is_some_and(|sender| sender.try_send(request).is_ok())
    }

    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "The CLI passes the compute GPU switch"
    )]
    pub(crate) fn calibrate(
        &mut self,
        threads: Option<usize>,
        allow_gpu: bool,
        cached: Option<Profile>,
    ) {
        self.calibrating = self.submit(Request::Calibrate(Calibration {
            threads,
            allow_gpu,
            cached,
        }));
    }

    pub(crate) const fn calibrated(&mut self) {
        self.calibrating = false;
    }

    pub(crate) fn dispatch(&mut self, profile: &Profile, work: Vec<Work>, until: Instant) -> bool {
        let Some(identity) = work.first().map(BatchKey::from) else {
            return false;
        };
        if self.calibrating
            || self.live().count() >= WINDOW
            || self.live().any(|key| key == identity)
        {
            return false;
        }
        let batch = Batch {
            identity,
            threads: profile.threads,
            gpu: profile.gpu,
            work,
            until,
        };
        self.enqueue(batch)
    }

    fn enqueue(&mut self, batch: Batch) -> bool {
        if self.submitted.len() == SUBMITTED {
            // Repeated cancellation can fill both windows with stale events.
            // Retain only the new live window; cancel can still remove either.
            self.waiting.push_back(batch);
            return true;
        }
        let progress = if self.timed {
            Progress::timed()
        } else {
            Progress::default()
        };
        let flight = Arc::new(Flight::new(batch.identity, progress));
        if !self.submit(Request::Compute(batch, Arc::clone(&flight))) {
            return false;
        }
        self.submitted.push(flight);
        true
    }

    pub(crate) fn finish(&mut self, key: &Arc<AtomicBool>) -> bool {
        let Some(index) = self
            .submitted
            .iter()
            .position(|flight| Arc::ptr_eq(key, &flight.key))
        else {
            return false;
        };
        let finished = self.submitted.swap_remove(index);
        self.totals.include(&finished, Instant::now());
        if let Some(next) = self.waiting.pop_front() {
            // A stopped device thread closes events and is reported by Runtime.
            let _ = self.enqueue(next);
        }
        !key.load(Ordering::Acquire)
    }

    pub(crate) fn cancel_batch(&mut self, batch: BatchKey) {
        self.waiting.retain(|pending| pending.identity != batch);
        for flight in self.submitted.iter().filter(|flight| flight.batch == batch) {
            flight.key.store(true, Ordering::Release);
        }
    }

    pub(crate) fn cancel(&mut self) {
        self.waiting.clear();
        for flight in &self.submitted {
            flight.key.store(true, Ordering::Release);
        }
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.cancel();
        self.events.close();
        drop(self.requests.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Batch, Calibration, Completion, Executor, Flight, Request, compute_loop};
    use model::{BatchKey, Challenge, Pixel, Profile, Work};
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };
    use tokio::{sync::mpsc, task::yield_now, time::timeout};

    #[test]
    fn worker_bench_cannot_enable_network_modes() {
        use crate::Options;
        use clap::Parser as _;

        assert!(
            Options::try_parse_from(["code-paint", "--bench-worker", "--no-gpu", "--threads", "1"])
                .is_ok(),
            "standalone CPU benchmark"
        );
        for mode in [
            "--benchmark",
            "--coordinator",
            "--dry-run",
            "--simulator=127.0.0.1:0",
        ] {
            assert!(
                Options::try_parse_from(["code-paint", "--bench-worker", mode]).is_err(),
                "conflicting mode {mode}"
            );
        }
    }

    #[test]
    fn stale_gpu_only_profile_cannot_disable_cpu_on_restart() {
        let profile = Profile {
            threads: 0,
            gpu: true,
            fingerprint: compute::fingerprint(),
            ..Profile::default()
        };
        assert!(
            !Calibration::reusable(&profile),
            "a GPU-only profile must be recalibrated"
        );
    }

    fn work(first: u64) -> Work {
        Work {
            id: first,
            generation: 1,
            start: 0,
            attempts: 1,
            challenge: Challenge {
                epoch: [0; 16],
                bits: 1,
                kib: 64,
            },
            pixel: Pixel::default(),
        }
    }

    fn lease() -> Instant {
        Instant::now()
            .checked_add(Duration::from_secs(30))
            .expect("short lease")
    }

    fn accelerated(first: u64) -> Request {
        let task = work(first);
        let identity = BatchKey::from(&task);
        let batch = Batch {
            identity,
            threads: 0,
            gpu: true,
            work: vec![task],
            until: lease(),
        };
        Request::Compute(
            batch,
            Arc::new(Flight::new(identity, compute::Progress::default())),
        )
    }

    // Emulate only device availability: all search work still runs on the CPU.
    fn broken_device(mut request: Request) -> Completion {
        let Request::Compute(batch, _) = &mut request else {
            panic!("unexpected calibration");
        };
        if !batch.gpu {
            return request.run();
        }
        batch.gpu = false;
        batch.threads = 1;
        let mut done = request.run();
        let Completion::Computed {
            run: Ok(report), ..
        } = &mut done
        else {
            panic!("failed CPU fallback");
        };
        report.warning = Some("GPU unavailable".into());
        done
    }

    #[test]
    fn gpu_failure_disables_prefetch_before_the_first_completion_is_read() {
        let (sender, mut events) = mpsc::channel(3);
        let queue = [accelerated(1), accelerated(2), accelerated(3)];
        compute_loop(queue, &sender, broken_device);
        for expected in [1, 2, 3] {
            let Completion::Computed {
                run: Ok(report), ..
            } = events.try_recv().expect("completion")
            else {
                panic!("missing CPU result");
            };
            assert_eq!(report.outcomes[0].id, expected, "ordered CPU work");
            assert_eq!(report.cpu_hashes, 1, "real CPU fallback");
            assert_eq!(
                report.warning.is_some(),
                expected == 1,
                "only one failed GPU open"
            );
        }
    }

    fn repaired_device(request: Request) -> Completion {
        let Request::Calibrate(probe) = request else {
            return broken_device(request);
        };
        Completion::Calibrated(Ok(probe.cached.unwrap_or_else(|| Profile {
            threads: 1,
            gpu: true,
            ..Profile::default()
        })))
    }

    #[test]
    fn explicit_recalibration_can_reenable_the_device_after_failure() {
        let probe = Request::Calibrate(Calibration {
            threads: None,
            allow_gpu: true,
            cached: Some(Profile::default()),
        });
        let (sender, mut events) = mpsc::channel(3);
        let queue = [accelerated(1), probe, accelerated(2)];
        compute_loop(queue, &sender, repaired_device);
        let _ = events.try_recv().expect("original failure");
        let _ = events.try_recv().expect("calibration");
        let Completion::Computed {
            run: Ok(report), ..
        } = events.try_recv().expect("next batch")
        else {
            panic!("missing post-calibration result");
        };
        assert!(
            report.warning.is_some(),
            "fresh calibration permits a new GPU attempt"
        );
    }

    fn dispatch(executor: &mut Executor, task: Work, until: Instant) -> bool {
        let profile = Profile {
            threads: 1,
            ..Profile::default()
        };
        executor.dispatch(&profile, vec![task], until)
    }

    async fn wait_for_events(executor: &Executor, count: usize) {
        timeout(Duration::from_secs(5), async {
            while executor.events.len() < count {
                yield_now().await;
            }
        })
        .await
        .expect("device must keep working without a completion reader");
    }

    async fn completed(executor: &mut Executor) -> Option<u64> {
        let completion = timeout(Duration::from_secs(5), executor.events.recv())
            .await
            .expect("completion");
        let Some(Completion::Computed { key, batch, run }) = completion else {
            panic!("missing compute event");
        };
        executor.finish(&key).then(|| {
            let outcome = run.expect("CPU run").outcomes[0];
            assert_eq!(batch, BatchKey::from(&outcome), "completion identity");
            outcome.id
        })
    }

    #[tokio::test]
    async fn expired_assignment_never_publishes() {
        let mut executor = Executor::new().expect("start compute thread");
        assert!(dispatch(&mut executor, work(1), Instant::now()), "queued");
        assert_eq!(
            completed(&mut executor).await,
            None,
            "expired lease rejected"
        );
        assert!(!executor.busy(), "expired lease frees the executor");
        assert_eq!(executor.counters().active, Duration::ZERO, "no active work");
    }

    fn fill_window(executor: &mut Executor) {
        for first in 1..=4 {
            let mut task = work(first);
            if first == 2 {
                task.challenge.kib = 128;
            }
            assert!(dispatch(executor, task, lease()), "available credit");
        }
    }

    #[tokio::test]
    async fn a_full_window_runs_without_waiting_for_the_first_reply() {
        let mut executor = Executor::new().expect("start compute thread");
        fill_window(&mut executor);
        assert!(!dispatch(&mut executor, work(5), lease()), "window full");
        wait_for_events(&executor, 4).await;
        let before = executor.counters();
        assert_eq!((before.cpu, before.gpu, before.units), (4, 0, 320), "costs");
        let second = BatchKey::from(&work(2));
        assert_eq!(executor.processed_units(second), 128, "only this lease");
        assert!(!before.active.is_zero(), "actual device time");
        for first in 1..=4 {
            assert_eq!(completed(&mut executor).await, Some(first), "ordered reply");
        }
        assert_eq!(executor.processed_units(second), 0, "retired lease");
        assert_eq!(executor.counters(), before, "no double counting");
    }

    #[tokio::test]
    async fn stale_completion_cannot_free_a_reissued_slot_or_its_sibling() {
        let mut executor = Executor::new().expect("start compute thread");
        for first in 1..=4 {
            assert!(dispatch(&mut executor, work(first), lease()), "submitted");
        }
        wait_for_events(&executor, 4).await;
        let first_key = BatchKey::from(&work(1));
        executor.cancel_batch(first_key);
        assert_eq!(
            executor.processed_units(first_key),
            0,
            "exclude revoked work"
        );
        assert!(dispatch(&mut executor, work(1), lease()), "reissued key");
        assert_eq!(completed(&mut executor).await, None, "stale completion");
        assert!(!dispatch(&mut executor, work(5), lease()), "still full");
        for first in [2, 3, 4, 1] {
            assert_eq!(completed(&mut executor).await, Some(first), "live replies");
        }
        assert_eq!(executor.counters().cpu, 5, "include revoked actual work");
    }

    #[tokio::test]
    async fn active_cancellation_keeps_partial_work_and_runs_the_next_batch() {
        let mut executor = Executor::new().expect("start compute thread");
        let mut long = work(1);
        long.challenge.bits = 34;
        long.attempts = 4_096;
        assert!(dispatch(&mut executor, long, lease()), "first");
        let partial = live_counters(&executor).await;
        assert!(!partial.active.is_zero(), "elapsed time while computing");
        assert!(dispatch(&mut executor, work(2), lease()), "second");
        executor.cancel_batch(BatchKey::from(&long));
        assert_eq!(completed(&mut executor).await, None, "first revoked");
        assert_eq!(completed(&mut executor).await, Some(2), "second accepted");
        let after = executor.counters();
        assert!(after.cpu > partial.cpu, "prefetch also counted");
        assert!(after.active >= partial.active, "time never goes backwards");
        assert_eq!(after.units, after.cpu.saturating_mul(64), "partial costs");
    }

    async fn live_counters(executor: &Executor) -> super::Counters {
        timeout(Duration::from_secs(5), async {
            while executor.counters().cpu == 0 {
                yield_now().await;
            }
            executor.counters()
        })
        .await
        .expect("CPU progress visible before cancellation")
    }

    #[tokio::test]
    async fn repeated_revocations_do_not_lose_the_newest_window() {
        let mut executor = Executor::new().expect("start compute thread");
        for first in 1..=8 {
            assert!(dispatch(&mut executor, work(first), lease()), "accepted");
            executor.cancel();
        }
        assert!(dispatch(&mut executor, work(9), lease()), "replacement");
        assert!(dispatch(&mut executor, work(10), lease()), "prefetch");
        executor.cancel_batch(BatchKey::from(&work(10)));
        assert!(dispatch(&mut executor, work(11), lease()), "new prefetch");
        let mut live = Vec::new();
        while executor.busy() {
            live.extend(completed(&mut executor).await);
        }
        assert_eq!(live, [9, 11], "only current work survives");
    }

    #[tokio::test]
    async fn cancellation_releases_the_window_before_old_completions_arrive() {
        let mut executor = Executor::new().expect("start compute thread");
        for first in 1..=4 {
            assert!(dispatch(&mut executor, work(first), lease()), "submitted");
        }
        executor.cancel();
        assert!(!executor.busy(), "cancelled window is available");
        for first in 5..=8 {
            assert!(dispatch(&mut executor, work(first), lease()), "replacement");
        }
        wait_for_events(&executor, 8).await;
        for _ in 1..=4 {
            assert_eq!(completed(&mut executor).await, None, "stale reply");
        }
        for first in 5..=8 {
            assert_eq!(completed(&mut executor).await, Some(first), "new reply");
        }
    }
}
