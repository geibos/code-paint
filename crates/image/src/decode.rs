use std::{
    fs::{self, File},
    io::{Cursor, Read as _},
    path::Path,
};

use anyhow::{Context as _, Result, bail, ensure};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits, RgbaImage, imageops};
use model::{Board, Request};

use crate::{Artwork, Dot, Origin, Size};

const MAX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SIDE: u32 = 16 * 1024;
const MAX_SOURCE_PIXELS: u32 = 16 * 1024 * 1024;
const MAX_OUTPUT_PIXELS: u32 = 4 * 1024 * 1024;

pub(super) fn load(req: &Request, board: &Board, position: Option<Origin>) -> Result<Artwork> {
    validate_board(board)?;
    let bytes = read_file(&req.path).with_context(|| {
        let file = req.path.file_name().unwrap_or_default().to_string_lossy();
        format!("Cannot read {file}")
    })?;
    let decoder = open_decoder(&bytes)?;
    let (width, height) = output_size(req, board, position, decoder.dimensions())?;
    let source = DynamicImage::from_decoder(decoder).context("Corrupt image data")?;
    drop(bytes);
    let rgba = if (width, height) == (source.width(), source.height()) {
        source.into_rgba8()
    } else {
        resize(source, width, height)
    };
    Ok(Artwork {
        width,
        height,
        dots: visible(&rgba)?,
        order: req.order,
    })
}

fn validate_board(board: &Board) -> Result<()> {
    let range = 1..=u32::from(u16::MAX) + 1;
    ensure!(
        range.contains(&board.width) && range.contains(&board.height),
        "Invalid board dimensions"
    );
    let area = usize::try_from(board.width)?
        .checked_mul(usize::try_from(board.height)?)
        .context("Board area overflow")?;
    ensure!(
        board.rgb.len() == area,
        "Board RGB size does not match dimensions"
    );
    ensure!(
        board.heat.as_ref().is_none_or(|heat| heat.len() == area),
        "Invalid heat map size"
    );

    Ok(())
}

fn open_decoder(bytes: &[u8]) -> Result<impl ImageDecoder + '_> {
    let mut reader = ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
    // The JPEG decoder deliberately tolerates truncation, and decoding a PNG frame
    // does not necessarily consume the final IEND chunk.
    match reader.format() {
        Some(ImageFormat::Jpeg) => ensure!(bytes.ends_with(&[0xff, 0xd9]), "Incomplete JPEG"),
        Some(ImageFormat::Png) => {
            ensure!(bytes.ends_with(b"\0\0\0\0IEND\xaeB`\x82"), "Incomplete PNG");
        }
        _ => bail!("Expected a PNG or JPEG image"),
    }
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_SIDE);
    limits.max_image_height = Some(MAX_SIDE);
    limits.max_alloc = Some(128 * 1024 * 1024);
    reader.limits(limits);
    reader
        .into_decoder()
        .context("Invalid or oversized image header")
}

fn output_size(
    req: &Request,
    board: &Board,
    position: Option<Origin>,
    (original_width, original_height): Size,
) -> Result<Size> {
    ensure!(
        (1..=MAX_SOURCE_PIXELS).contains(&original_width.saturating_mul(original_height)),
        "Image must contain 1 to {MAX_SOURCE_PIXELS} pixels"
    );
    let (width, height) = dimensions(req, original_width, original_height)?;
    let (left, top) = position.unwrap_or_default();
    ensure!(
        width <= board.width.saturating_sub(u32::from(left))
            && height <= board.height.saturating_sub(u32::from(top)),
        "Image {width}x{height} does not fit the board at ({left}, {top})"
    );
    ensure!(
        width.saturating_mul(height) <= MAX_OUTPUT_PIXELS,
        "Output exceeds {MAX_OUTPUT_PIXELS} pixels"
    );

    Ok((width, height))
}

fn visible(rgba: &RgbaImage) -> Result<Vec<Dot>> {
    let mut dots = Vec::new();
    for (col, row, pixel) in rgba.enumerate_pixels() {
        let [_, _, _, alpha] = pixel.0;
        if alpha != 0 {
            dots.push(Dot {
                col: col.try_into()?,
                row: row.try_into()?,
                rgba: pixel.0,
            });
        }
    }
    ensure!(!dots.is_empty(), "Image is fully transparent at this size");
    Ok(dots)
}

fn read_file(path: &Path) -> Result<Vec<u8>> {
    let metadata = fs::metadata(path)?;
    ensure!(metadata.is_file(), "Choose a regular image file");
    ensure!(
        (1..=MAX_BYTES).contains(&metadata.len()),
        "Image must be nonempty and at most 64 MiB"
    );
    // A file can grow between stat and read. Never let the JPEG decoder read
    // unbounded input or open the path again after checking the header.
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len())?);
    let count = File::open(path)?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(count <= usize::try_from(MAX_BYTES)?, "Image exceeds 64 MiB");
    Ok(bytes)
}

fn scale(side: u32, input: u32, output: u32) -> Result<u32> {
    let base = u64::from(input);
    let scaled = u64::from(side)
        .saturating_mul(u64::from(output))
        .saturating_add(base >> 1)
        .div_euclid(base);
    Ok(u32::try_from(scaled.max(1))?)
}

fn dimensions(req: &Request, width: u32, height: u32) -> Result<Size> {
    match (req.width, req.height) {
        (Some(0), _) | (_, Some(0)) => bail!("Image dimensions must be positive"),
        (Some(_), Some(_)) => bail!("Set either width or height, not both"),
        (Some(cols), None) => Ok((cols, scale(height, width, cols)?)),
        (None, Some(rows)) => Ok((scale(width, height, rows)?, rows)),
        (None, None) => Ok((width, height)),
    }
}

fn resize(image: DynamicImage, width: u32, height: u32) -> RgbaImage {
    // Keep fractional premultiplied channels even at low alpha. Straight-alpha
    // filtering would bleed hidden RGB from transparent pixels into the edges.
    let mut input = image.into_rgba32f();
    for pixel in input.pixels_mut() {
        let [red, green, blue, alpha] = &mut pixel.0;
        *red *= *alpha;
        *green *= *alpha;
        *blue *= *alpha;
    }
    let mut output = imageops::resize(&input, width, height, imageops::FilterType::Lanczos3);
    drop(input);
    for pixel in output.pixels_mut() {
        let [red, green, blue, alpha] = &mut pixel.0;
        if *alpha > 0.0 {
            *red = (*red / *alpha).clamp(0.0, 1.0);
            *green = (*green / *alpha).clamp(0.0, 1.0);
            *blue = (*blue / *alpha).clamp(0.0, 1.0);
        }
    }
    DynamicImage::ImageRgba32F(output).into_rgba8()
}
