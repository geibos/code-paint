//! Public preparation and ordering contracts, exercised against real local files.

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, fs};

    use anyhow::{Context as _, Result, bail, ensure};
    use image::{DynamicImage, ImageFormat, RgbImage, Rgba, RgbaImage};
    use model::{Board, Candidate, Order, Pixel, Request};
    use paint_image::{plan, prepare, targets};
    use tempfile::NamedTempFile;

    const ORDERS: [Order; 4] = [
        Order::Progressive,
        Order::Scanline,
        Order::Center,
        Order::Random,
    ];

    fn file() -> Result<NamedTempFile> {
        Ok(NamedTempFile::new_in(env!("CARGO_MANIFEST_DIR"))?)
    }

    fn png(image: &RgbaImage) -> Result<NamedTempFile> {
        let mut input = file()?;
        image.write_to(input.as_file_mut(), ImageFormat::Png)?;
        Ok(input)
    }

    fn white(width: u32, height: u32) -> Result<NamedTempFile> {
        png(&RgbaImage::from_pixel(width, height, Rgba([255; 4])))
    }

    fn request(input: &NamedTempFile) -> Request {
        Request {
            path: input.path().to_owned(),
            ..Request::default()
        }
    }

    fn black(width: u16, height: u16) -> Board {
        let count = usize::from(width).saturating_mul(usize::from(height));
        Board {
            width: width.into(),
            height: height.into(),
            rgb: vec![[0; 3]; count],
            heat: Some(vec![0; count]),
        }
    }

    #[test]
    fn rejects_missing_empty_malformed_and_transparent_input() -> Result<()> {
        let board = black(2, 2);
        let empty = file()?;
        let req = request(&empty);
        ensure!(plan(&req, &board).is_err(), "empty source");
        fs::write(empty.path(), b"\x89PNG\r\n\x1a\nnot an image")?;
        ensure!(prepare(&req, &board).is_err(), "broken PNG");
        fs::write(empty.path(), b"GIF89a")?;
        ensure!(prepare(&req, &board).is_err(), "unsupported format");
        empty.close()?;
        ensure!(prepare(&req, &board).is_err(), "missing path");
        let transparent = png(&RgbaImage::from_pixel(1, 1, Rgba([255, 0, 255, 0])))?;
        ensure!(
            prepare(&request(&transparent), &board).is_err(),
            "no visible pixels"
        );
        Ok(())
    }

    #[test]
    fn rejects_oversized_source_even_when_scaled_down() -> Result<()> {
        let wide = white(32 * 1024, 1)?;
        let mut req = request(&wide);
        req.width = Some(1);
        ensure!(
            prepare(&req, &black(1, 1)).is_err(),
            "limit applies before resize"
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_scale_requests() -> Result<()> {
        let input = white(2, 2)?;
        let board = black(3, 3);
        let mut req = request(&input);
        for (width, height) in [
            (Some(0), None),
            (None, Some(0)),
            (Some(1), Some(1)),
            (Some(u32::MAX), None),
        ] {
            req.width = width;
            req.height = height;
            ensure!(
                prepare(&req, &board).is_err(),
                "invalid scaling {width:?} {height:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn never_crops_or_accepts_corrupt_board_buffers() -> Result<()> {
        let input = white(2, 2)?;
        let mut board = black(3, 3);
        let mut req = request(&input);
        req.position = Some((2, 1));
        ensure!(plan(&req, &board).is_err(), "right edge outside");
        ensure!(
            targets(&req, &board, 0, u16::MAX).is_err(),
            "bottom edge outside"
        );
        req.position = None;
        ensure!(plan(&req, &black(1, 2)).is_err(), "original does not fit");
        board.heat = Some(vec![0]);
        ensure!(plan(&req, &board).is_err(), "short heat map");
        board.heat = None;
        board.rgb.clear();
        ensure!(plan(&req, &board).is_err(), "missing board RGB");
        Ok(())
    }

    fn check_blend(candidate: &Candidate) {
        let counts = (candidate.x, candidate.y, candidate.total, candidate.matched);
        assert_eq!(counts, (1, 1, 2, 1), "only visible targets count");
        assert_eq!(
            candidate.cost.to_bits(),
            1.0_f64.to_bits(),
            "one base price"
        );
        let before = [[0, 0, 255], [0; 3], [0; 3]];
        let after = [[100, 0, 127], [0; 3], [0; 3]];
        assert_eq!(candidate.background.rgb, before, "original crop");
        assert_eq!(candidate.preview.rgb, after, "composited crop");
    }

    fn check_frozen(lists: &[Vec<Pixel>]) {
        let first = Pixel {
            x: 1,
            y: 1,
            rgb: [100, 0, 127],
        };
        let matched = Pixel {
            x: 3,
            y: 1,
            rgb: [0; 3],
        };
        assert_eq!(lists, [vec![first, matched]], "frozen target list");
    }

    #[test]
    fn manual_without_heat_freezes_blend_and_keeps_matches() -> Result<()> {
        let mut source = RgbaImage::new(3, 1);
        source.put_pixel(0, 0, Rgba([200, 0, 0, 128]));
        source.put_pixel(1, 0, Rgba([255, 255, 255, 0]));
        source.put_pixel(2, 0, Rgba([0, 0, 0, 255]));
        let input = png(&source)?;
        let mut board = black(4, 2);
        board.heat = None;
        *board.rgb.get_mut(5).context("blue background")? = [0, 0, 255];
        let mut req = request(&input);
        req.position = Some((1, 1));
        req.order = Order::Scanline;
        let (preview, lists) = plan(&req, &board)?;
        input.close()?;
        board.rgb.fill([255; 3]);
        ensure!(!preview.heat_known, "unknown heat must be visible");
        ensure!(preview.candidates.len() == 1, "one manual placement");
        check_blend(preview.candidates.first().context("manual placement")?);
        check_frozen(&lists);
        Ok(())
    }

    fn check_ranking(candidates: &[Candidate]) {
        let placements: Vec<_> = candidates
            .iter()
            .map(|place| (place.x, place.matched, place.cost))
            .collect();
        let expected = [
            (3, 1, 1.0),
            (0, 0, 2.0),
            (4, 0, 5.0),
            (2, 1, 8.0),
            (1, 0, 9.0),
        ];
        assert_eq!(placements, expected, "hot matching pixel costs nothing");
    }

    #[test]
    fn auto_ranks_only_changed_pixels_and_pairs_the_exact_targets() -> Result<()> {
        let input = white(2, 1)?;
        let req = request(&input);
        let mut board = black(6, 1);
        *board.rgb.get_mut(3).context("white pixel")? = [255; 3];
        board.heat = Some(vec![0, 0, 3, 12, 0, 2]);
        let (preview, lists) = plan(&req, &board)?;
        ensure!(preview.heat_known, "map was available");
        ensure!(
            preview.candidates.len() == lists.len(),
            "one list per candidate"
        );
        check_ranking(&preview.candidates);
        for (candidate, pixels) in preview.candidates.iter().zip(lists) {
            let expected = targets(&req, &board, candidate.x, candidate.y)?;
            ensure!(pixels == expected, "pair must survive ranking");
        }
        Ok(())
    }

    #[test]
    fn all_matching_placement_costs_nothing() -> Result<()> {
        let input = white(2, 1)?;
        let mut board = black(6, 1);
        board.rgb.fill([255; 3]);
        let matched = prepare(&request(&input), &board)?;
        let best = matched.candidates.first().context("matched placement")?;
        ensure!(
            (best.matched, best.total, best.cost) == (2, 2, 0.0),
            "no changes"
        );
        Ok(())
    }

    #[test]
    fn scaled_edges_do_not_leak_invisible_green_into_red() -> Result<()> {
        let mut source = RgbaImage::from_pixel(2, 1, Rgba([0, 255, 0, 0]));
        source.put_pixel(0, 0, Rgba([255, 0, 0, 255]));
        let input = png(&source)?;
        let mut req = request(&input);
        req.width = Some(1);
        let reduced = targets(&req, &black(1, 1), 0, 0)?;
        let [pixel] = reduced.as_slice() else {
            bail!("missing blended pixel");
        };
        ensure!(
            matches!(pixel.rgb, [127..=128, 0, 0]),
            "only half red, never green"
        );
        req.width = None;
        req.height = Some(2);
        let preview = prepare(&req, &black(4, 2))?;
        ensure!((preview.width, preview.height) == (4, 2), "preserve aspect");
        Ok(())
    }

    #[test]
    fn reads_jpeg_by_content_and_rejects_truncation() -> Result<()> {
        let mut input = file()?;
        DynamicImage::ImageRgb8(RgbImage::new(4, 2))
            .write_to(input.as_file_mut(), ImageFormat::Jpeg)?;
        let mut req = request(&input);
        req.width = Some(2);
        let board = black(2, 1);
        let preview = prepare(&req, &board)?;
        ensure!((preview.width, preview.height) == (2, 1), "JPEG dimensions");
        let len = input.as_file().metadata()?.len();
        input.as_file().set_len(len.saturating_sub(2))?;
        ensure!(plan(&req, &board).is_err(), "missing JPEG end marker");
        Ok(())
    }

    fn check_sample(candidate: &Candidate, frozen: &[Pixel], width: u32) {
        let counts = (candidate.matched, candidate.total, candidate.cost);
        assert_eq!(counts, (1, 5120, 5126.0), "exact accounting");
        assert_eq!(frozen.len(), 5120, "full resolution");
        assert!(candidate.preview.width < width, "compact preview");
        assert_eq!(
            candidate.preview.width, candidate.background.width,
            "same crop"
        );
        let white_preview = candidate.preview.rgb.iter().all(|color| *color == [255; 3]);
        assert!(white_preview, "composite is all white");
    }

    #[test]
    fn sampled_search_reports_exact_totals_and_downsizes_only_thumbnails() -> Result<()> {
        let input = white(160, 32)?;
        let mut board = black(213, 63);
        // All 1,728 origins include both points. The first matches despite heat;
        // the second is changed and costs 8 rather than 1.
        let index = 31 * 213 + 100;
        *board.rgb.get_mut(index).context("matched pixel")? = [255; 3];
        let map = board.heat.as_mut().context("heat")?;
        *map.get_mut(index).context("matched pixel heat")? = 12;
        *map.get_mut(index + 1).context("changed pixel heat")? = 3;
        let (preview, lists) = plan(&request(&input), &board)?;
        let mut unique = BTreeSet::new();
        for (candidate, frozen) in preview.candidates.iter().zip(lists) {
            let fresh = unique.insert((candidate.x, candidate.y));
            ensure!(fresh, "distinct suggestions");
            check_sample(candidate, &frozen, preview.width);
        }
        ensure!(
            (2..=5).contains(&unique.len()),
            "several bounded suggestions"
        );
        Ok(())
    }

    fn check_stage(order: Order, pixels: &[Pixel]) {
        let mut prefix = pixels.iter().take(4);
        match order {
            Order::Scanline => assert!(prefix.all(|dot| dot.y == 0), "first row before second"),
            Order::Center => {
                let center = |dot: &Pixel| (1..=2).contains(&dot.x) && (1..=2).contains(&dot.y);
                assert!(prefix.all(center), "center before edge");
            }
            Order::Progressive | Order::Random => {}
        }
    }

    #[test]
    fn heat_can_reorder_peers_but_not_cross_a_stage_boundary() -> Result<()> {
        let input = white(4, 4)?;
        let mut board = black(4, 4);
        let mut req = request(&input);
        let map = board.heat.as_mut().context("heat")?;
        *map.first_mut().context("corner")? = 10;
        *map.get_mut(5).context("first center pixel")? = 10;
        for mode in ORDERS {
            req.order = mode;
            let pixels = targets(&req, &board, 0, 0)?;
            let first = pixels.first().context("first pixel")?;
            ensure!(
                !matches!((first.x, first.y), (0, 0) | (1, 1)),
                "hot pixel led {mode:?}"
            );
            check_stage(mode, &pixels);
        }
        Ok(())
    }

    type Coordinate = (u16, u16);

    fn check_prefix(order: Order, prefix: &[Coordinate]) {
        match order {
            Order::Center => assert_eq!(prefix.first(), Some(&(7, 6)), "center first"),
            Order::Scanline => assert_eq!(prefix, [(3, 2), (4, 2), (5, 2), (6, 2)], "row first"),
            Order::Progressive => assert!(
                prefix.iter().any(|&(col, row)| col >= 7 && row >= 6),
                "sample across both axes"
            ),
            Order::Random => {}
        }
    }

    #[test]
    fn all_orders_cover_each_coordinate_once_and_have_distinct_starts() -> Result<()> {
        let input = white(9, 9)?;
        let mut req = request(&input);
        let board = black(12, 11);
        let mut starts = BTreeSet::new();
        let expected: BTreeSet<_> = (2..11)
            .flat_map(|row| (3..12).map(move |col| (col, row)))
            .collect();
        for order in ORDERS {
            req.order = order;
            let pixels = targets(&req, &board, 3, 2)?;
            let repeated = targets(&req, &board, 3, 2)?;
            ensure!(pixels == repeated, "stable for {order:?}");
            let prefix: Vec<_> = pixels.iter().take(4).map(|dot| (dot.x, dot.y)).collect();
            check_prefix(order, &prefix);
            ensure!(starts.insert(prefix), "orders must differ");
            let actual: BTreeSet<_> = pixels.iter().map(|dot| (dot.x, dot.y)).collect();
            ensure!(actual == expected, "all coordinates in {order:?}");
            ensure!(pixels.len() == 81, "no duplicates");
        }
        Ok(())
    }
}
