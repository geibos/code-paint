use serde::{Deserialize, Serialize};

/// A target color at an absolute canvas coordinate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pixel {
    /// Zero-based column from the left.
    #[expect(clippy::min_ident_chars, reason = "Canvas wire key x")]
    pub x: u16,
    /// Zero-based row from the top.
    #[expect(clippy::min_ident_chars, reason = "Canvas wire key y")]
    pub y: u16,
    /// Red, green and blue channels in that order.
    pub rgb: [u8; 3],
}

/// A canvas snapshot or a preview thumbnail, stored in row-major order.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Board {
    /// Number of columns.
    pub width: u32,
    /// Number of rows.
    pub height: u32,
    /// RGB triples starting at the top left.
    pub rgb: Vec<[u8; 3]>,
    /// Per-pixel difficulty surcharges in bits, when available.
    pub heat: Option<Vec<u8>>,
}

impl Board {
    /// Returns the RGB offset, or `None` outside the dimensions or stored pixels.
    #[must_use]
    pub fn index(&self, column: u16, row: u16) -> Option<usize> {
        if u32::from(column) >= self.width || u32::from(row) >= self.height {
            return None;
        }
        let stride = usize::try_from(self.width).ok()?;
        let start = usize::from(row).checked_mul(stride)?;
        let offset = start.checked_add(usize::from(column))?;
        (offset < self.rgb.len()).then_some(offset)
    }

    /// Returns whether the stored color at the target coordinate equals the target color.
    #[must_use]
    pub fn matches(&self, pixel: Pixel) -> bool {
        self.index(pixel.x, pixel.y)
            .and_then(|offset| self.rgb.get(offset))
            == Some(&pixel.rgb)
    }
}
