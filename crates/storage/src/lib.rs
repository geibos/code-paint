//! Durable local settings, frozen image targets and a shared per-pixel write journal.

use anyhow::{Result, ensure};
use model::{PaintMode, Pixel, Profile, Request};
use rusqlite::{Connection, OptionalExtension as _, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::path::Path;
use uuid::Uuid;

mod codec;
mod journal;
mod manifest;
mod repair;
#[cfg(test)]
mod tests;
mod validation;

/// Saved target, independent of the original path or a later background change.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Service identity, including simulator or dry-run selection.
    pub endpoint: String,
    /// Event deadline supplied by the server.
    pub ends_at: String,
    /// Board dimensions at preparation.
    pub board_size: (u32, u32),
    /// Scaled image dimensions, including transparent margins.
    pub size: (u32, u32),
    /// Source, selected position, order and mode.
    pub request: Request,
    /// Author fixed for this job.
    pub author: String,
    /// All targets including those originally matching.
    pub pixels: Vec<Pixel>,
    /// Ordered image memberships. An empty list represents one legacy Once job.
    pub images: Vec<Layer>,
}

/// One independently controlled picture on the shared canvas.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Layer {
    /// Original request with the selected position.
    pub request: Request,
    /// Scaled dimensions, including transparent borders.
    pub size: (u32, u32),
    /// How to maintain the picture after drawing.
    pub mode: PaintMode,
    /// Whether the operator suspended this image.
    pub paused: bool,
    /// Unique indices in [`Checkpoint::pixels`] in this image's traversal order.
    pub indices: Vec<usize>,
    /// Mutable pass state, journaled independently from the frozen manifest.
    #[serde(skip)]
    pub repair: RepairProgress,
}

/// A finite image must stay stopped after restoration until explicitly retried.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepairTerminal {
    /// No further work is required.
    Finished,
    /// The pass ended with unresolved pixels or exhausted its repair budget.
    Incomplete,
}

/// Durable scheduling state of one image.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairProgress {
    /// Most matching targets seen in a repair check.
    pub best: Option<usize>,
    /// Consecutive checks without improvement.
    pub stalled: u8,
    /// Whether and why automatic work ended.
    pub terminal: Option<RepairTerminal>,
    /// Whether this image has already held the drawing slot.
    pub started: bool,
}

/// Durable progress and retry limits for a single target pixel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mark {
    /// Not yet visited or explicitly retried.
    #[default]
    Open,
    /// Intent logged, but the server may or may not have received the request.
    Pending,
    /// Server confirmed publication.
    Accepted,
    /// The board already matched.
    Matched,
    /// Requires explicit retry.
    Unresolved,
    /// Still open, with some of its automatic retry budget already consumed.
    Budget {
        /// Compute slices already spent.
        slices: u8,
        /// Conflicts with other painters.
        conflicts: u8,
        /// Revoked leases.
        revoked: u8,
    },
    /// Open again after an initial pass; keep the next picture's foreground slot.
    Rework {
        /// Compute slices already spent.
        slices: u8,
        /// Conflicts with other painters.
        conflicts: u8,
        /// Revoked leases.
        revoked: u8,
    },
    /// A new live Once image explicitly requested a pass over a shared target.
    Revisit,
}

type Change = (usize, Mark);
type RepairChange = (usize, RepairProgress);
type SavedJob = (Checkpoint, Vec<Mark>);

/// Last requested values to persist alongside the next progress transaction.
#[derive(Default)]
pub struct Preferences {
    /// The next job's author, never the current target's frozen identity.
    pub author: Option<String>,
    /// Most recent hardware calibration or fallback.
    pub profile: Option<Profile>,
}

impl Preferences {
    /// Whether there is nothing to persist.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.author.is_none() && self.profile.is_none()
    }
}

fn setting<T: Serialize + ?Sized>(
    connection: &Connection,
    key: &str,
    preference: &T,
) -> Result<()> {
    let _ = connection.execute(
        "INSERT OR REPLACE INTO settings VALUES(?1,?2)",
        params![key, serde_json::to_string(preference)?],
    )?;
    Ok(())
}

/// Database owned by one application process.
pub struct Store(Connection);

impl Store {
    /// Open local state and create its schema if necessary.
    ///
    /// # Errors
    /// Returns database and filesystem errors rather than discarding previous work.
    pub fn open(path: &Path) -> Result<Self> {
        let mut connection = Connection::open(path)?;
        connection.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, json TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS job(
                 id INTEGER PRIMARY KEY CHECK(id=1), target BLOB NOT NULL, pixels INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS progress(start INTEGER PRIMARY KEY, marks BLOB NOT NULL);",
        )?;
        repair::install(&mut connection)?;
        Ok(Self(connection))
    }

    /// Fetch a typed setting.
    ///
    /// # Errors
    /// Propagates database and deserialization failures.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let stored: Option<String> = self
            .0
            .query_row("SELECT json FROM settings WHERE key=?1", [key], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(stored.as_deref().map(serde_json::from_str).transpose()?)
    }

    /// Update a setting atomically.
    ///
    /// # Errors
    /// Propagates serialization and database failures.
    pub fn set<T: Serialize + ?Sized>(&self, key: &str, preference: &T) -> Result<()> {
        setting(&self.0, key, preference)
    }

    /// Get or persist the node UUID, independent of device name or address.
    ///
    /// # Errors
    /// Fails if the stable identity cannot be persisted.
    pub fn node_id(&self) -> Result<String> {
        if let Some(existing) = self.get("node")? {
            return Ok(existing);
        }
        let fresh = Uuid::new_v4().to_string();
        self.set("node", &fresh)?;
        Ok(fresh)
    }

    /// Check for a checkpoint without loading its image.
    ///
    /// # Errors
    /// Propagates database errors.
    pub fn unfinished(&self) -> Result<bool> {
        Ok(self
            .0
            .query_row("SELECT EXISTS(SELECT 1 FROM job)", [], |row| row.get(0))?)
    }

    /// Atomically start a new job and clear stale progress.
    ///
    /// # Errors
    /// Refuses implicit replacement of a saved target.
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "The shared API passes the user's explicit replacement confirmation as a flag"
    )]
    pub fn replace(&mut self, checkpoint: &Checkpoint, confirmed: bool) -> Result<()> {
        ensure!(
            confirmed || !self.unfinished()?,
            "Confirm replacement of the unfinished job"
        );
        self.write(checkpoint, None)
    }

    /// Atomically install an edited target and its remapped progress.
    ///
    /// # Errors
    /// Invalid manifests, mismatched marks or failed writes leave the old job intact.
    pub fn replace_with_marks(&mut self, saved: &Checkpoint, marks: &[Mark]) -> Result<()> {
        saved.check_marks(marks)?;
        self.write(saved, Some(marks))
    }

    fn write(&mut self, checkpoint: &Checkpoint, marks: Option<&[Mark]>) -> Result<()> {
        let target = codec::encode(checkpoint)?;
        let transaction = self.0.transaction()?;
        let _ = transaction.execute("DELETE FROM progress", [])?;
        let _ = transaction.execute(
            "INSERT OR REPLACE INTO job VALUES(1,?1,?2)",
            params![target, i64::try_from(checkpoint.pixels.len())?],
        )?;
        repair::replace(&transaction, &checkpoint.images)?;
        if let Some(progress) = marks {
            journal::replace(&transaction, progress)?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Flush a batch of changes, in order, before the corresponding submissions.
    ///
    /// # Errors
    /// No requests may be dispatched if this fails.
    pub fn record(&mut self, changes: &[Change]) -> Result<()> {
        self.apply(changes, &Preferences::default())
    }

    /// Persist pending preferences and progress together, with one durable commit.
    ///
    /// # Errors
    /// Any failure invalidates the whole batch, including all publication intents.
    pub fn apply(&mut self, changes: &[Change], settings: &Preferences) -> Result<()> {
        self.apply_progress(changes, settings, &[])
    }

    /// Commit pixel updates, preferences and per-image budgets together.
    ///
    /// # Errors
    /// Unknown indices and failed writes roll back the entire batch.
    pub fn apply_progress(
        &mut self,
        changes: &[Change],
        settings: &Preferences,
        repairs: &[RepairChange],
    ) -> Result<()> {
        if changes.is_empty() && settings.is_empty() && repairs.is_empty() {
            return Ok(());
        }
        let transaction = self.0.transaction()?;
        if let Some(author) = &settings.author {
            setting(&transaction, "author", author)?;
        }
        if let Some(profile) = &settings.profile {
            setting(&transaction, "profile", profile)?;
        }
        if !changes.is_empty() {
            journal::record(&transaction, changes)?;
        }
        if !repairs.is_empty() {
            repair::record(&transaction, repairs)?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Restore frozen pixels, not expired leases or previous sessions.
    ///
    /// # Errors
    /// Rejects unreadable or inconsistent checkpoints.
    pub fn load(&self) -> Result<Option<SavedJob>> {
        let mut target = self.0.prepare(
            "SELECT CASE WHEN length(target)<=?1 THEN target END,pixels FROM job WHERE id=1",
        )?;
        let mut jobs = target.query([i64::try_from(codec::MAX_BYTES)?])?;
        let Some(job) = jobs.next()? else {
            return Ok(None);
        };
        let total = usize::try_from(job.get::<_, i64>(1)?)?;
        let mut saved = codec::decode(job.get_ref(0)?.as_blob()?, total)?;
        repair::restore(&self.0, &mut saved.images)?;
        let marks = journal::restore(&self.0, total)?;
        Ok(Some((saved, marks)))
    }

    /// Discard only the current job; preferences persist.
    ///
    /// # Errors
    /// Propagates database errors.
    pub fn finish(&mut self) -> Result<()> {
        let transaction = self.0.transaction()?;
        transaction
            .execute_batch("DELETE FROM progress; DELETE FROM image_progress; DELETE FROM job;")?;
        transaction.commit()?;
        Ok(())
    }
}
