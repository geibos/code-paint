//! Sparse progress pages keyed by the first pixel index in each page.

use super::{Change, Mark};
use anyhow::{Context as _, Result, ensure};
use rusqlite::{Connection, Statement, Transaction, params};
use std::collections::{BTreeMap, btree_map::Entry};

const PAGE_SIZE: usize = 1024;
const OFFSET_MASK: usize = PAGE_SIZE - 1;
// Postcard needs a two-byte length and at most one tag and three counters per mark.
const MAX_BYTES: usize = 2 + PAGE_SIZE * 4;

type Pages = BTreeMap<usize, Vec<Mark>>;

fn page_length(start: usize, total: usize) -> Result<usize> {
    ensure!(
        start < total && start & OFFSET_MASK == 0,
        "Invalid journal page"
    );
    Ok(total.saturating_sub(start).min(PAGE_SIZE))
}

fn decode(blob: &[u8], length: usize) -> Result<Vec<Mark>> {
    ensure!(blob.len() <= MAX_BYTES, "Oversized journal page");
    let (marks, tail) = postcard::take_from_bytes::<Vec<Mark>>(blob)?;
    ensure!(
        marks.len() == length && tail.is_empty(),
        "Invalid journal page length"
    );
    Ok(marks)
}

fn read_page(query: &mut Statement<'_>, start: usize, total: usize) -> Result<Vec<Mark>> {
    let length = page_length(start, total)?;
    let mut rows = query.query([i64::try_from(start)?])?;
    let Some(row) = rows.next()? else {
        return Ok(vec![Mark::Open; length]);
    };
    decode(row.get_ref(0)?.as_blob()?, length)
}

fn apply(page: &mut [Mark], changes: &[Change]) -> Result<()> {
    for &(index, mark) in changes {
        let slot = page
            .get_mut(index & OFFSET_MASK)
            .context("Invalid checkpoint index")?;
        *slot = mark;
    }
    Ok(())
}

fn collect_pages(transaction: &Transaction<'_>, changes: &[Change]) -> Result<Pages> {
    let count: i64 =
        transaction.query_row("SELECT pixels FROM job WHERE id=1", [], |row| row.get(0))?;
    let total = usize::try_from(count)?;
    let mut select = transaction.prepare_cached("SELECT marks FROM progress WHERE start=?1")?;
    let mut pages = Pages::new();
    // A dense initial pass looks up each page just once. Interleaved updates
    // still share the same dirty page and retain their original order.
    for group in changes.chunk_by(|left, right| left.0 & !OFFSET_MASK == right.0 & !OFFSET_MASK) {
        let start = group.first().context("Empty journal group")?.0 & !OFFSET_MASK;
        let page = match pages.entry(start) {
            Entry::Occupied(found) => found.into_mut(),
            Entry::Vacant(new) => new.insert(read_page(&mut select, start, total)?),
        };
        apply(page, group)?;
    }
    Ok(pages)
}

pub(super) fn record(transaction: &Transaction<'_>, changes: &[Change]) -> Result<()> {
    let pages = collect_pages(transaction, changes)?;
    write_pages(
        transaction,
        pages.iter().map(|(&start, page)| (start, page.as_slice())),
    )
}

pub(super) fn replace(transaction: &Transaction<'_>, marks: &[Mark]) -> Result<()> {
    let pages = marks
        .chunks(PAGE_SIZE)
        .enumerate()
        .filter(|(_, page)| page.iter().any(|&mark| mark != Mark::Open))
        .map(|(number, page)| (number.saturating_mul(PAGE_SIZE), page));
    write_pages(transaction, pages)
}

fn write_pages<'page>(
    transaction: &Transaction<'_>,
    pages: impl Iterator<Item = (usize, &'page [Mark])>,
) -> Result<()> {
    let mut update = transaction.prepare_cached("INSERT OR REPLACE INTO progress VALUES(?1,?2)")?;
    let mut buffer = [0; MAX_BYTES];
    for (start, page) in pages {
        let blob: &[u8] = postcard::to_slice(page, &mut buffer)?;
        let _ = update.execute(params![i64::try_from(start)?, blob])?;
    }
    Ok(())
}

pub(super) fn restore(connection: &Connection, total: usize) -> Result<Vec<Mark>> {
    let mut marks = vec![Mark::Open; total];
    let mut query = connection.prepare("SELECT start,marks FROM progress")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let start = usize::try_from(row.get::<_, i64>(0)?)?;
        let length = page_length(start, total)?;
        let page = decode(row.get_ref(1)?.as_blob()?, length)?;
        let end = start.saturating_add(length);
        marks
            .get_mut(start..end)
            .context("Invalid journal range")?
            .copy_from_slice(&page);
    }
    Ok(marks)
}
