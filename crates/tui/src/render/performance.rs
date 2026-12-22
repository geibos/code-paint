use core::fmt::Write as _;

use model::{Performance, Snapshot};
use ratatui::{Frame, layout::Rect, style::Stylize as _, text::Line, widgets::Block};

use super::{GOLD, IRIS, MINT, SKY, State, TEXT, line, middle, network, row};

fn reading(measurement: Option<f64>) -> String {
    let Some(number) = measurement else {
        return "--".into();
    };
    if number != 0.0 && !(0.005..1_000_000.0).contains(&number.abs()) {
        format!("{number:.2e}")
    } else {
        format!("{number:.2}")
    }
}

fn signed(measurement: Option<f64>) -> String {
    let Some(number) = measurement else {
        return "--".into();
    };
    if number != 0.0 && !(0.005..10_000.0).contains(&number.abs()) {
        format!("{number:+.1e}")
    } else {
        format!("{number:+.2}")
    }
}

pub(super) fn caption(block: Block<'static>, width: u16, stats: &Performance) -> Block<'static> {
    let net = signed(stats.net_ps);
    let efficiency = signed(stats.efficiency);
    // Reserve both borders, the panel name and the labels around the readings.
    let space = usize::from(width.saturating_sub(26));
    let title = if net.len().saturating_add(efficiency.len()) <= space {
        format!(" Net {net}/s Eff {efficiency} ")
    } else {
        format!(" Δ{net} ×{efficiency} ")
    };
    let tint = if stats.net_ps.is_some_and(|speed| speed < 0.0) {
        GOLD
    } else {
        MINT
    };
    block.title(Line::from(title).right_aligned().fg(tint))
}

fn rates(width: u16, stats: &Performance) -> String {
    let expected = reading(stats.expected_ps);
    let confirmed = reading(stats.confirmed_ps);
    let space = usize::from(width.saturating_sub(25));
    if expected.len().saturating_add(confirmed.len()) <= space {
        format!("Expected {expected} Confirmed {confirmed} px/s")
    } else {
        format!("Exp {expected} OK {confirmed} px/s")
    }
}

fn means(frame: &mut Frame, area: Rect, stats: &Performance) {
    let hashes = reading(stats.mean_hashes);
    let work = reading(stats.mean_kib_hashes);
    let price = format!("Mean hashes/px {hashes}");
    let weighted = format!("Mean KiB·hashes/px {work}");
    line(frame, row(area, 0), price, TEXT);
    line(frame, row(area, 1), weighted, TEXT);
}

fn bucket(width: u16, peak: u64, bits: u8, quotes: u64) -> Line<'static> {
    let cells = u128::from(width.saturating_sub(31).min(60));
    let filled = cells
        .saturating_mul(u128::from(quotes))
        .div_ceil(u128::from(peak.max(1)));
    let bars = "█".repeat(usize::try_from(filled).unwrap_or_default());
    Line::from(vec![
        format!("{bits:>3} bits  {quotes:<20} ").fg(TEXT),
        bars.fg(SKY),
    ])
}

fn price_title(stats: &Performance, page: usize, pages: usize) -> String {
    let window = reading(Some(stats.seconds));
    let empty = if stats.prices.is_empty() { "  --" } else { "" };
    let mut title = format!("Prices · quotes over {window}s{empty}");
    if pages > 1 {
        let _ = write!(title, "  ↑↓ {}/{pages}", page.saturating_add(1));
    }
    title
}

fn prices(frame: &mut Frame, area: Rect, stats: &Performance, view: &State) -> Rect {
    // Keep the minute graph below the histogram even at 50×15.
    let rows = usize::from(area.height.saturating_sub(2)).max(1);
    let pages = stats.prices.len().div_ceil(rows).max(1);
    let page = view.page_index(pages);
    line(frame, row(area, 0), price_title(stats, page, pages), IRIS);
    let peak = stats.prices.values().copied().max().unwrap_or_default();
    let offset = page.saturating_mul(rows);
    let visible = stats.prices.iter().skip(offset).take(rows);
    for (index, (&bits, &quotes)) in (1..).zip(visible) {
        let label = bucket(area.width, peak, bits, quotes);
        line(frame, row(area, index), label, TEXT);
    }
    let used = u16::try_from(rows.min(stats.prices.len())).unwrap_or_default();
    middle(area, used.saturating_add(1), 0)
}

pub(super) fn draw(frame: &mut Frame, area: Rect, snapshot: &Snapshot, view: &State) -> Rect {
    if !snapshot.coordinator || !network::show_pass(snapshot.phase) {
        return area;
    }
    let stats = &snapshot.performance;
    line(frame, row(area, 0), rates(area.width, stats), MINT);
    if !view.expanded {
        return middle(area, 1, 0);
    }
    means(frame, middle(area, 1, 0), stats);
    prices(frame, middle(area, 3, 0), stats, view)
}
