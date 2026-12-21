//! Blocking compute stays off Tokio's network and terminal threads.
use anyhow::{Context as _, Result};
use compute::Execution;
use model::{Profile, Work};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread::{Builder, JoinHandle},
    time::Instant,
};
use tokio::sync::mpsc;

pub(crate) enum Completion {
    Calibrated(Result<Profile>),
    Computed {
        key: Arc<AtomicBool>,
        run: Result<Execution>,
    },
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
    threads: usize,
    gpu: bool,
    work: Vec<Work>,
    until: Instant,
}

enum Request {
    Calibrate(Calibration),
    Compute(Batch, Arc<AtomicBool>),
}

impl Request {
    fn run(self) -> Completion {
        match self {
            Self::Calibrate(probe) => Completion::Calibrated(probe.run()),
            Self::Compute(batch, key) => {
                if Instant::now() >= batch.until {
                    key.store(true, Ordering::Release);
                }
                let profile = Profile {
                    threads: batch.threads,
                    gpu: batch.gpu,
                    ..Profile::default()
                };
                let run = compute::execute(&profile, &batch.work, &key);
                Completion::Computed { key, run }
            }
        }
    }
}

fn compute_loop(receiver: Receiver<Request>, sender: &mpsc::Sender<Completion>) {
    for request in receiver {
        if sender.is_closed() || sender.try_send(request.run()).is_err() {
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
    running: Option<Arc<AtomicBool>>,
    replacement: Option<Batch>,
    calibrating: bool,
}

impl Executor {
    pub(crate) fn new() -> Result<Self> {
        let (sender, events) = mpsc::channel(1);
        let (requests, receiver) = sync_channel::<Request>(1);
        let worker = Builder::new()
            .name("compute".into())
            .spawn(move || compute_loop(receiver, &sender))
            .context("Starting compute thread")?;
        Ok(Self {
            events,
            requests: Some(requests),
            worker: Some(worker),
            running: None,
            replacement: None,
            calibrating: false,
        })
    }

    pub(crate) const fn busy(&self) -> bool {
        self.running.is_some() || self.calibrating
    }

    pub(crate) const fn calibrating(&self) -> bool {
        self.calibrating
    }

    fn submit(&self, request: Request) {
        // Only one request is submitted between completions. A disconnected
        // receiver also closes events, which the runtime reports as an error.
        if let Some(sender) = &self.requests {
            let _ = sender.send(request);
        }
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
        self.calibrating = true;
        self.submit(Request::Calibrate(Calibration {
            threads,
            allow_gpu,
            cached,
        }));
    }

    pub(crate) const fn calibrated(&mut self) {
        self.calibrating = false;
    }

    pub(crate) fn dispatch(&mut self, profile: &Profile, work: Vec<Work>, until: Instant) {
        let batch = Batch {
            threads: profile.threads,
            gpu: profile.gpu,
            work,
            until,
        };
        if self.running.is_some() {
            // A new lease may arrive before the cancelled device call returns.
            self.cancel();
            self.replacement = Some(batch);
        } else {
            self.start(batch);
        }
    }

    fn start(&mut self, batch: Batch) {
        let key = Arc::new(AtomicBool::new(false));
        self.running = Some(Arc::clone(&key));
        self.submit(Request::Compute(batch, key));
    }

    pub(crate) fn finish(&mut self, key: &Arc<AtomicBool>) -> bool {
        if self
            .running
            .as_ref()
            .is_none_or(|active| !Arc::ptr_eq(key, active))
        {
            return false;
        }
        self.running = None;
        if let Some(batch) = self.replacement.take() {
            self.start(batch);
        }
        !key.load(Ordering::Acquire)
    }

    pub(crate) fn cancel(&mut self) {
        self.replacement = None;
        if let Some(active) = &self.running {
            active.store(true, Ordering::Release);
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
    use super::{Calibration, Completion, Executor};
    use model::{Challenge, Pixel, Profile, Work};
    use std::time::{Duration, Instant};
    use tokio::time::timeout;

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

    fn dispatch(executor: &mut Executor, generation: u64, until: Instant) {
        let profile = Profile {
            threads: 1,
            ..Profile::default()
        };
        let work = Work {
            id: 1,
            generation,
            start: 0,
            attempts: 1,
            challenge: Challenge {
                epoch: [0; 16],
                bits: 1,
                kib: 64,
            },
            pixel: Pixel::default(),
        };
        executor.dispatch(&profile, vec![work], until);
    }

    async fn completed(executor: &mut Executor) -> Option<u64> {
        let completion = timeout(Duration::from_secs(5), executor.events.recv())
            .await
            .expect("completion");
        let Some(Completion::Computed { key, run }) = completion else {
            panic!("missing compute event");
        };
        executor
            .finish(&key)
            .then(|| run.expect("CPU run").outcomes[0].generation)
    }

    #[tokio::test]
    async fn expired_assignment_never_publishes() {
        let mut executor = Executor::new().expect("start compute thread");
        dispatch(&mut executor, 1, Instant::now());
        assert_eq!(
            completed(&mut executor).await,
            None,
            "expired lease rejected"
        );
        assert!(!executor.busy(), "expired lease frees the executor");
    }

    #[tokio::test]
    async fn cancellation_preserves_only_the_latest_replacement() {
        let mut executor = Executor::new().expect("start compute thread");
        let until = Instant::now()
            .checked_add(Duration::from_secs(30))
            .expect("short lease");
        dispatch(&mut executor, 1, until);
        executor.cancel();
        dispatch(&mut executor, 2, until);
        executor.cancel();
        dispatch(&mut executor, 3, until);
        assert_eq!(completed(&mut executor).await, None, "first lease revoked");
        assert_eq!(
            completed(&mut executor).await,
            Some(3),
            "newest lease accepted"
        );
        assert!(!executor.busy(), "replacement completed");
    }
}
