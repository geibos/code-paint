//! One outstanding transaction owns the connection. While it runs the scheduler
//! coalesces progress in Job, preferences in two slots and proofs in Pipeline.
use crate::prepare::{Edited, Launch, SavedJob};
use anyhow::{Context as _, Error, Result};
use engine::{JournalMeter, RequestTiming};
use model::{JournalStats, Profile};
use std::{mem, time::Instant};
use storage::{Mark, Preferences, RepairProgress, Store};
use tokio::task::JoinSet;

#[cfg(test)]
mod tests;

type Change = (usize, Mark);
type RepairChange = (usize, RepairProgress);

pub(crate) enum Saved {
    Progress,
    Loaded(Box<SavedJob>),
    Replaced(Box<Launch>),
    Edited(Box<Edited>),
    Completed,
    Cleared,
}

pub(crate) struct Done {
    store: Store,
    outcome: Result<Saved>,
    started: Instant,
    finished: Instant,
}

struct Batch {
    rows: usize,
    submitted: Instant,
}

pub(crate) struct Journal {
    connection: Option<Store>,
    active: JoinSet<Done>,
    preferences: Preferences,
    progress: Option<Batch>,
    meter: JournalMeter,
}

impl Journal {
    pub(crate) fn new(store: Store) -> Result<Self> {
        Ok(Self {
            connection: Some(store),
            active: JoinSet::new(),
            preferences: Preferences::default(),
            progress: None,
            meter: JournalMeter::new()?,
        })
    }

    pub(crate) fn stats(&self) -> JournalStats {
        self.meter.stats()
    }

    pub(crate) fn reset_stats(&mut self) {
        // A late acknowledgement still returns the connection, but belongs to the old pass.
        self.progress = None;
        self.meter.reset();
    }

    #[cfg(test)]
    pub(crate) fn idle(&mut self) -> Result<&mut Store> {
        self.connection.as_mut().context("Journal in use")
    }

    pub(crate) fn busy(&self) -> bool {
        !self.active.is_empty()
    }

    pub(crate) fn profile(&mut self, profile: &Profile) {
        self.preferences.profile = Some(profile.clone());
    }

    pub(crate) fn author(&mut self, author: &str) {
        self.preferences.author = Some(author.to_owned());
    }

    pub(crate) fn start(
        &mut self,
        work: impl FnOnce(&mut Store) -> Result<Saved> + Send + 'static,
    ) -> Result<()> {
        let mut store = self
            .connection
            .take()
            .context("Waiting for local journal")?;
        let _task = self.active.spawn_blocking(move || {
            let started = Instant::now();
            let outcome = work(&mut store);
            Done {
                store,
                outcome,
                started,
                finished: Instant::now(),
            }
        });
        Ok(())
    }

    pub(super) fn record(
        &mut self,
        changes: Vec<Change>,
        repairs: Vec<RepairChange>,
    ) -> Result<()> {
        let settings = mem::take(&mut self.preferences);
        let rows = changes.len();
        let submitted = Instant::now();
        self.start(move |store| {
            store.apply_progress(&changes, &settings, &repairs)?;
            Ok(Saved::Progress)
        })?;
        // Settings-only flushes use the same writer but aren't progress batches.
        self.progress = (rows != 0).then_some(Batch { rows, submitted });
        Ok(())
    }

    /// cancel-safe: yes; a started settings write stays in the set, and
    /// `join_next` never consumes the acknowledgement in a losing select arm.
    pub(crate) async fn next(&mut self) -> Option<Result<Done>> {
        if !self.busy()
            && !self.preferences.is_empty()
            && let Err(error) = self.record(Vec::new(), Vec::new())
        {
            return Some(Err(error));
        }
        self.active
            .join_next()
            .await
            .map(|joined| joined.map_err(Error::from))
    }

    pub(super) fn accept(&mut self, done: Done) -> Result<Saved> {
        self.connection = Some(done.store);
        if let Some(Batch { rows, submitted }) = self.progress.take() {
            let timing = RequestTiming {
                start: done.started.saturating_duration_since(submitted),
                service: done.finished.saturating_duration_since(done.started),
                delivery: done.finished.elapsed(),
            };
            self.meter.record(rows, timing, &done.outcome);
        }
        done.outcome
    }
}
