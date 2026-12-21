//! The legacy Postcard record starts with a UTF-8 endpoint. A one-byte
//! string containing 0xff can never start such a record, even on downgrade.

use super::{
    Checkpoint, Layer, RepairProgress,
    validation::{MAX_IMAGES, MAX_MEMBERSHIPS, MAX_OUTPUT, MAX_PIXELS},
};
use anyhow::{Result, ensure};
use postcard::{take_from_bytes, to_stdvec};
use serde::de::DeserializeOwned;

const MAGIC: [u8; 2] = [1, 0xff];
pub(super) const FIRST_MANIFEST: [u8; 3] = [1, 0xff, 1];
const VERSION: u8 = 2;
type Decoded<'blob, Output> = Result<(Output, &'blob [u8])>;
// Nine bytes per pixel, four per membership and room for image paths.
pub(super) const MAX_BYTES: usize = 320 * 1024 * 1024;

pub(super) fn encode(saved: &Checkpoint) -> Result<Vec<u8>> {
    ensure!(saved.pixels.len() <= MAX_PIXELS, "Too many targets");
    let blob = if saved.images.is_empty() {
        to_stdvec(&(
            &saved.endpoint,
            &saved.ends_at,
            saved.board_size,
            saved.size,
            &saved.request,
            &saved.author,
            &saved.pixels,
        ))?
    } else {
        saved.validate()?;
        to_stdvec(&(MAGIC, VERSION, saved))?
    };
    ensure!(blob.len() <= MAX_BYTES, "Oversized checkpoint");
    Ok(blob)
}

pub(super) fn decode(blob: &[u8], total: usize) -> Result<Checkpoint> {
    ensure!(total <= MAX_PIXELS, "Too many targets");
    if let Some(tagged) = blob.strip_prefix(&MAGIC) {
        let (version, body) = take_from_bytes::<u8>(tagged)?;
        ensure!(
            matches!(version, 1 | VERSION),
            "Unsupported checkpoint version"
        );
        let (mut saved, tail) = target(body, total)?;
        saved.images = images(tail, total)?;
        saved.validate()?;
        Ok(saved)
    } else {
        let (legacy, tail) = target(blob, total)?;
        ensure!(tail.is_empty(), "Invalid legacy checkpoint length");
        Ok(legacy)
    }
}

fn target(blob: &[u8], total: usize) -> Decoded<'_, Checkpoint> {
    let ((endpoint, ends_at, board_size, size, request, author), raster) = take_from_bytes(blob)?;
    let (pixels, tail) = bounded_list(raster, total)?;
    ensure!(pixels.len() == total, "Invalid checkpoint pixel count");
    let saved = Checkpoint {
        endpoint,
        ends_at,
        board_size,
        size,
        request,
        author,
        pixels,
        images: Vec::new(),
    };
    Ok((saved, tail))
}

// Inspect each Postcard length before deserializing its vector. Bounding the
// BLOB alone would still allow a long run of single-byte indices to expand 8x.
fn bounded_list<Element: DeserializeOwned>(blob: &[u8], limit: usize) -> Decoded<'_, Vec<Element>> {
    let (count, _) = take_from_bytes::<usize>(blob)?;
    ensure!(count <= limit, "Oversized checkpoint list");
    Ok(take_from_bytes(blob)?)
}

fn images(blob: &[u8], total: usize) -> Result<Vec<Layer>> {
    let (count, mut tail) = take_from_bytes::<usize>(blob)?;
    ensure!((1..=MAX_IMAGES).contains(&count), "Invalid image count");
    let mut layers = Vec::with_capacity(count);
    let mut remaining = MAX_MEMBERSHIPS;
    for _ in 0..count {
        let ((request, size, mode, paused), list) = take_from_bytes(tail)?;
        let (indices, rest) = bounded_list(list, remaining.min(total).min(MAX_OUTPUT))?;
        remaining = remaining.saturating_sub(indices.len());
        layers.push(Layer {
            request,
            size,
            mode,
            paused,
            indices,
            repair: RepairProgress::default(),
        });
        tail = rest;
    }
    ensure!(tail.is_empty(), "Invalid checkpoint length");
    Ok(layers)
}
