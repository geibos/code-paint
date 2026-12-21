//! One outstanding transaction owns the connection. While it runs the scheduler
//! coalesces progress in Job, preferences in two slots and proofs in Pipeline.
use crate::prepare::{Launch, SavedJob};
use anyhow::{Context as _, Error, Result};
use model::Profile;
use std::mem;
use storage::{Mark, Preferences, Store};
use tokio::task::JoinSet;

type Change = (usize, Mark);

pub(crate) enum Saved {
    Progress,
    Loaded(Box<SavedJob>),
    Replaced(Box<Launch>),
    Completed,
    Cleared,
}

pub(crate) struct Done(Store, Result<Saved>);

pub(crate) struct Journal {
    connection: Option<Store>,
    active: JoinSet<Done>,
    preferences: Preferences,
}

impl Journal {
    pub(crate) fn new(store: Store) -> Self {
        Self {
            connection: Some(store),
            active: JoinSet::new(),
            preferences: Preferences::default(),
        }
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
            let outcome = work(&mut store);
            Done(store, outcome)
        });
        Ok(())
    }

    pub(super) fn record(&mut self, changes: Vec<Change>) -> Result<()> {
        let settings = mem::take(&mut self.preferences);
        self.start(move |store| {
            store.apply(&changes, &settings)?;
            Ok(Saved::Progress)
        })
    }

    /// cancel-safe: yes; a started settings write stays in the set, and
    /// `join_next` never consumes the acknowledgement in a losing select arm.
    pub(crate) async fn next(&mut self) -> Option<Result<Done>> {
        if !self.busy()
            && !self.preferences.is_empty()
            && let Err(error) = self.record(Vec::new())
        {
            return Some(Err(error));
        }
        self.active
            .join_next()
            .await
            .map(|joined| joined.map_err(Error::from))
    }

    pub(super) fn accept(&mut self, done: Done) -> Result<Saved> {
        self.connection = Some(done.0);
        done.1
    }
}
