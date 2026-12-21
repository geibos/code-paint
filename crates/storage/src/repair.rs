//! Small per-image scheduling records, separate from the immutable raster.

use super::{Layer, RepairChange, RepairProgress, codec, validation::MAX_OUTPUT};
use anyhow::{Context as _, Result, ensure};
use rusqlite::{Connection, Transaction, params};

const MAX_BYTES: usize = 16;

impl RepairProgress {
    pub(super) fn validate(self, total: usize) -> Result<()> {
        ensure!(
            self.best.is_none_or(|best| best <= total),
            "Invalid repair score"
        );
        ensure!(self.stalled <= 3, "Invalid repair budget");
        Ok(())
    }
}

pub(super) fn install(connection: &mut Connection) -> Result<()> {
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='image_progress')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        let transaction = connection.transaction()?;
        transaction.execute_batch(
            "CREATE TABLE image_progress(
                image INTEGER PRIMARY KEY, members INTEGER NOT NULL, state BLOB NOT NULL
             );",
        )?;
        migrate(&transaction)?;
        transaction.commit()?;
    }
    Ok(())
}

// Only the first manifest format predates the progress table. Leave old
// single-image jobs untouched until the operator chooses to restore one.
fn migrate(transaction: &Transaction<'_>) -> Result<()> {
    let mut query = transaction.prepare(
        "SELECT CASE WHEN length(target)<=?1 THEN target END,pixels
         FROM job WHERE id=1 AND substr(target,1,3)=?2",
    )?;
    let mut rows = query.query(params![
        i64::try_from(codec::MAX_BYTES)?,
        codec::FIRST_MANIFEST.as_slice()
    ])?;
    if let Some(row) = rows.next()? {
        let total = usize::try_from(row.get::<_, i64>(1)?)?;
        let saved = codec::decode(row.get_ref(0)?.as_blob()?, total)?;
        replace(transaction, &saved.images)?;
        let _ = transaction.execute(
            "UPDATE job SET target=?1 WHERE id=1",
            [codec::encode(&saved)?],
        )?;
    }
    Ok(())
}

pub(super) fn replace(transaction: &Transaction<'_>, layers: &[Layer]) -> Result<()> {
    let _ = transaction.execute("DELETE FROM image_progress", [])?;
    let mut insert = transaction.prepare_cached("INSERT INTO image_progress VALUES(?1,?2,?3)")?;
    let mut buffer = [0; MAX_BYTES];
    for (index, layer) in layers.iter().enumerate() {
        let encoded: &[u8] = postcard::to_slice(&layer.repair, &mut buffer)?;
        let members = i64::try_from(layer.indices.len())?;
        let _ = insert.execute(params![i64::try_from(index)?, members, encoded])?;
    }
    Ok(())
}

pub(super) fn record(transaction: &Transaction<'_>, updates: &[RepairChange]) -> Result<()> {
    let mut write = transaction
        .prepare_cached("UPDATE image_progress SET state=?1 WHERE image=?2 AND members>=?3")?;
    let mut buffer = [0; MAX_BYTES];
    for &(index, progress) in updates {
        progress.validate(MAX_OUTPUT)?;
        let encoded: &[u8] = postcard::to_slice(&progress, &mut buffer)?;
        let best = i64::try_from(progress.best.unwrap_or_default())?;
        let changed = write.execute(params![encoded, i64::try_from(index)?, best])?;
        ensure!(changed == 1, "Invalid image index or repair score");
    }
    Ok(())
}

fn decode(blob: &[u8], total: usize) -> Result<RepairProgress> {
    let (state, tail) = postcard::take_from_bytes::<RepairProgress>(blob)?;
    ensure!(tail.is_empty(), "Invalid image progress length");
    state.validate(total)?;
    Ok(state)
}

pub(super) fn restore(connection: &Connection, layers: &mut [Layer]) -> Result<()> {
    let mut select = connection.prepare(
        "SELECT image,members,CASE WHEN length(state)<=?1 THEN state END
         FROM image_progress ORDER BY image",
    )?;
    let mut rows = select.query([i64::try_from(MAX_BYTES)?])?;
    for (index, layer) in layers.iter_mut().enumerate() {
        let row = rows.next()?.context("Missing image progress")?;
        let number = usize::try_from(row.get::<_, i64>(0)?)?;
        let total = usize::try_from(row.get::<_, i64>(1)?)?;
        ensure!(
            number == index && total == layer.indices.len(),
            "Mismatched image progress"
        );
        layer.repair = decode(row.get_ref(2)?.as_blob()?, total)?;
    }
    ensure!(rows.next()?.is_none(), "Unexpected image progress");
    Ok(())
}
