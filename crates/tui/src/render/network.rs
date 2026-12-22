mod diagnostics;
mod transport;

use core::fmt::Write as _;
use core::iter::once;
use std::collections::VecDeque;

use model::{HttpStats, Phase, RequestStats, Snapshot, Stage, StatusCounts};
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize as _,
    text::{Line, Span},
    widgets::{Block, Row, Table},
};

use super::{CORAL, GOLD, IRIS, MUTED, SKY, State, TEXT, clean, line, middle, rate, row};

// Choosing a new destination changes dry_run before the old pass is cleared.
pub(super) const fn show_pass(phase: Phase) -> bool {
    matches!(
        phase,
        Phase::Running | Phase::Paused | Phase::Stopped | Phase::Finished | Phase::Conflict
    )
}

fn traffic(width: u16, snapshot: &Snapshot) -> String {
    let requests = request_rate(snapshot.requests_ps);
    let mut footer = format!(" {requests} req/s ");
    let available = usize::from(width.saturating_sub(2)).saturating_sub(footer.len());
    if available >= 7 {
        let digits = u16::try_from(available.saturating_sub(3)).unwrap_or_default();
        let queue = count(u64::try_from(snapshot.queued).unwrap_or(u64::MAX), digits);
        let _ = write!(footer, "Q {queue} ");
    }
    footer
}

fn totals(width: u16, snapshot: &Snapshot) -> String {
    let reconnects = format!("Reconnects {} ", snapshot.reconnects);
    if !show_pass(snapshot.phase) {
        return format!(" {reconnects}");
    }
    let (errors, conflicts) = (snapshot.errors, snapshot.conflicts);
    let mut footer = traffic(width, snapshot);
    let counts = if width >= 64 {
        format!(" Errors {errors}  Conflicts {conflicts}  ")
    } else {
        format!("Err {errors} Conf {conflicts} ")
    };
    for part in [reconnects, counts] {
        if footer.len().saturating_add(part.len()) <= usize::from(width.saturating_sub(2)) {
            footer.push_str(&part);
        }
    }
    footer
}

fn pressure(label: &str, fraction: f64) -> Span<'static> {
    let color = if fraction > 0.0 { GOLD } else { MUTED };
    let percent = fraction * 100.0;
    if percent > 0.0 && percent < 0.1 {
        format!(" {label} <0.1% ").fg(color)
    } else {
        format!(" {label} {percent:.1}% ").fg(color)
    }
}

fn stalls(width: u16, http: &HttpStats, top: &mut Line<'static>, bottom: &mut Line<'static>) {
    let short = (50..57).contains(&width) && http.pricing.slots.limit != 0;
    if http.pricing.slots.limit != 0 {
        let label = if short { "Stall GET" } else { "Price stall" };
        top.push_span(pressure(label, http.pricing_pressure));
    }
    if http.publish.slots.limit != 0 {
        let target = if width < 50 { bottom } else { top };
        let label = if short { "POST" } else { "POST stall" };
        target.push_span(pressure(label, http.publish_pressure));
    }
}

fn summary(
    block: Block<'static>,
    width: u16,
    snapshot: &Snapshot,
    (page, pages): (usize, usize),
) -> Block<'static> {
    let mut top = Line::default();
    let mut bottom = Line::default();
    if pages > 1 {
        bottom.push_span(format!(" ↑↓ {}/{pages} ", page.saturating_add(1)).fg(SKY));
    }
    if snapshot.phase == Phase::Running {
        stalls(width, &snapshot.http, &mut top, &mut bottom);
    }
    let taken = u16::try_from(bottom.width()).unwrap_or_default();
    let footer = totals(width.saturating_sub(taken), snapshot);
    block
        .title(top.right_aligned())
        .title_bottom(Line::from(footer).fg(MUTED))
        .title_bottom(bottom.right_aligned())
}

type Column = (&'static str, u16);

const OPERATIONS: [&str; 4] = ["GET price", "POST", "GET config", "GET RGB"];

fn slots(stage: Stage) -> Span<'static> {
    if stage.limit == 0 {
        return "--".fg(MUTED);
    }
    let color = if stage.used >= stage.limit {
        GOLD
    } else {
        TEXT
    };
    format!("{}/{}", stage.used, stage.limit).fg(color)
}

pub(super) fn millis(samples: u64, duration: f64) -> String {
    if samples == 0 {
        "--".into()
    } else if duration > 0.0 && duration < 0.001 {
        "<0.001".into()
    } else if duration > 0.0 && duration < 0.1 {
        format!("{duration:.3}")
    } else if duration >= 999_999.5 {
        format!("{duration:.1e}")
    } else if duration >= 1000.0 {
        format!("{duration:.0}")
    } else {
        format!("{duration:.1}")
    }
}

fn bar(sample: Option<f64>, peak: f64) -> char {
    let Some(delay) = sample else { return '×' };
    for (level, glyph) in (1..=7).zip("▁▂▃▄▅▆▇".chars()) {
        if delay * 8.0 <= peak * f64::from(level) {
            return glyph;
        }
    }
    '█'
}

type Heartbeats = VecDeque<Option<f64>>;

fn peer_label(samples: &Heartbeats, last: Option<f64>, peak: Option<f64>) -> String {
    let reading =
        |sample: Option<f64>| sample.map_or_else(|| "--".into(), |delay| millis(1, delay));
    let mut label = format!(
        "RTT ms  last {}  peak {}  {}/60",
        reading(last),
        reading(peak),
        samples.len()
    );
    if samples.contains(&None) {
        label.push_str("  × gap");
    }
    label
}

fn plot(frame: &mut Frame, area: Rect, samples: impl Iterator<Item = Option<f64>>, peak: f64) {
    let bars: String = samples.map(|sample| bar(sample, peak)).collect();
    line(frame, area, Line::from(bars).right_aligned(), SKY);
}

fn peer_plot(frame: &mut Frame, area: Rect, samples: &Heartbeats, peak: f64) {
    let series = samples.iter().copied();
    if area.height == 1 {
        plot(frame, area, series, peak);
    } else {
        line(frame, row(area, 0), "Older", MUTED);
        line(frame, row(area, 1), "Newer", MUTED);
        plot(frame, row(area, 0), series.clone().take(30), peak);
        plot(frame, row(area, 1), series.skip(30), peak);
    }
}

fn peer_chart(frame: &mut Frame, area: Rect, samples: &Heartbeats, last: Option<f64>) -> Rect {
    let peak = samples.iter().flatten().copied().reduce(f64::max);
    let label = peer_label(samples, last, peak);
    let width = usize::from(area.width);
    let scale = peak.unwrap_or_default();
    // A short dashboard has only three rows: headings, selected peer, RTT.
    if area.height < 6 {
        let bottom = row(area, area.height.saturating_sub(1));
        let space = width.saturating_sub(label.len().saturating_add(2));
        let skip = samples.len().saturating_sub(space);
        line(frame, bottom, label, IRIS);
        plot(frame, bottom, samples.iter().copied().skip(skip), scale);
        return middle(area, 0, 1);
    }
    let height = if samples.len() > width { 3 } else { 2 };
    let rest = middle(area, 0, height);
    let chart = middle(area, rest.height, 0);
    line(frame, row(chart, 0), label, IRIS);
    peer_plot(frame, middle(chart, 1, 0), samples, scale);
    rest
}

pub(super) fn peer(frame: &mut Frame, area: Rect, snapshot: &Snapshot, index: usize) -> Rect {
    let Some(node) = snapshot.nodes.get(index) else {
        return area;
    };
    if let Some(samples) = snapshot
        .rtt_history
        .get(&node.id)
        .filter(|history| !history.is_empty())
    {
        let last = samples.back().copied().flatten().filter(|_| node.connected);
        return peer_chart(frame, area, samples, last);
    }
    let status = if node.connected { "waiting" } else { "offline" };
    let bottom = row(area, area.height.saturating_sub(1));
    line(frame, bottom, format!("RTT ms  --  {status}"), MUTED);
    middle(area, 0, 1)
}

fn request_rate(speed: f64) -> String {
    if speed >= 999_950_000.0 {
        format!("{speed:.0e}")
    } else if speed >= 999_950.0 {
        format!("{:.1}M", speed / 1_000_000.0)
    } else {
        rate(speed)
    }
}

fn compact(frame: &mut Frame, area: Rect, name: &'static str, stats: &RequestStats) {
    let [_, p95, _] = stats.service_ms;
    let mut request = Line::from(vec![
        format!("{name:<10}").fg(SKY),
        slots(stats.slots),
        format!("  {}/s", request_rate(stats.rate)).fg(TEXT),
    ]);
    let timing = format!("  p95 {}", millis(stats.total, p95));
    if request.width().saturating_add(timing.len()) <= usize::from(area.width) {
        request.push_span(timing.fg(MUTED));
    }
    line(frame, area, request, TEXT);
}

// At 50 columns the labels and seven status counters still fit. Never truncate
// a counter to its leading digits when it grows beyond the width of its cell.
fn count(total: u64, width: u16) -> String {
    if total >= 10_u64.saturating_pow(u32::from(width)) {
        format!("{total:.0e}")
    } else {
        total.to_string()
    }
}

fn table<const N: usize>(
    http: &HttpStats,
    title: &'static str,
    columns: [Column; N],
    cells: impl Fn(&RequestStats) -> [Span<'static>; N],
) -> Table<'static> {
    let header = Row::new(once(title).chain(columns.map(|(label, _)| label)))
        .fg(IRIS)
        .bold();
    let widths =
        once(Constraint::Length(10)).chain(columns.map(|(_, width)| Constraint::Length(width)));
    let requests = [&http.pricing, &http.publish, &http.config, &http.board];
    let rows = OPERATIONS
        .into_iter()
        .zip(requests)
        .map(|(name, stats)| Row::new(once(name.fg(SKY)).chain(cells(stats))));
    Table::new(rows, widths).header(header)
}

fn service(http: &HttpStats) -> Table<'static> {
    let columns = [
        ("Slots", 9),
        ("req/s", 6),
        ("p50", 6),
        ("p95", 6),
        ("p99", 6),
    ];
    table(http, "Service", columns, |stats| {
        let [median, p95, p99] = stats.service_ms;
        [
            slots(stats.slots),
            Span::raw(request_rate(stats.rate)),
            Span::raw(millis(stats.total, median)),
            Span::raw(millis(stats.total, p95)),
            Span::raw(millis(stats.total, p99)),
        ]
    })
}

fn waits(http: &HttpStats) -> Table<'static> {
    let columns = [("Start", 7), ("Delivery", 9), ("Total", 9), ("OK", 9)];
    table(http, "Wait p95", columns, |stats| {
        [
            Span::raw(millis(stats.total, stats.start_ms)),
            Span::raw(millis(stats.total, stats.delivery_ms)),
            Span::raw(count(stats.total, 9)),
            Span::raw(count(stats.status.success, 9)),
        ]
    })
}

const fn failures(status: &StatusCounts) -> [u64; 7] {
    [
        status.invalid,
        status.forbidden,
        status.conflicts,
        status.limited,
        status.server,
        status.other,
        status.failed,
    ]
}

fn outcomes(http: &HttpStats, area: Rect) -> Table<'static> {
    // Reserve ten cells for the operation and one gap per adjacent column.
    let width = area.width.saturating_sub(17).div_euclid(7).min(9);
    let other = if width < 5 { "Othr" } else { "Other" };
    let labels = ["400", "403", "409", "429", "5xx", other, "Fail"];
    let columns = labels.map(|label| (label, width));
    table(http, "Outcomes", columns, |stats| {
        failures(&stats.status).map(|total| {
            if total == 0 {
                "0".fg(MUTED)
            } else {
                count(total, width).fg(GOLD)
            }
        })
    })
}

fn prices(frame: &mut Frame, area: Rect, http: &HttpStats) {
    let mut quotes = Line::default();
    if let Some(bits) = http.conflict_bits {
        let prefix = if area.width >= 48 { "Last " } else { "" };
        quotes.push_span(format!("{prefix}409: {bits} bits  ").fg(GOLD));
    }
    let prefix = u16::try_from(quotes.width()).unwrap_or_default();
    let width = area.width.saturating_sub(prefix);
    let digits = width.saturating_sub(13).div_euclid(2).max(4);
    let base = count(http.base_quotes, digits);
    let other = count(http.other_quotes, digits);
    quotes.push_span(format!("Base {base}  Other {other}"));
    line(frame, area, quotes, TEXT);
}

fn requests(frame: &mut Frame, area: Rect, http: &HttpStats) -> Rect {
    // Keep four lines for aggregate latency, the last problem and price counts.
    if area.width < 48 || area.height < 9 {
        compact(frame, row(area, 0), "GET price", &http.pricing);
        compact(frame, row(area, 1), "POST", &http.publish);
        return middle(area, 2, 0);
    }
    frame.render_widget(service(http), area);
    let mut rest = middle(area, 5, 0);
    if rest.height >= 14 {
        frame.render_widget(waits(http), rest);
        rest = middle(rest, 5, 0);
    }
    if rest.height >= 9 {
        frame.render_widget(outcomes(http, rest), rest);
        rest = middle(rest, 5, 0);
    }
    rest
}

fn aggregate(frame: &mut Frame, area: Rect, name: &str, samples: [f64; 3]) {
    let [_, _, high] = samples;
    let label = if high > 0.0 {
        let [median, p95, p99] = samples.map(|duration| millis(1, duration));
        format!("{name} p50/p95/p99  {median} / {p95} / {p99}")
    } else {
        format!("{name} p50/p95/p99  --")
    };
    if label.len() <= usize::from(area.width) {
        line(frame, area, label, MUTED);
    } else {
        let [_, p95, _] = samples;
        let delay = millis(u64::from(high > 0.0), p95);
        line(frame, area, format!("{name} p95 {delay}"), MUTED);
    }
}

const fn source(snapshot: &Snapshot) -> &'static str {
    if snapshot.dry_run || snapshot.dry_only {
        "Simulated"
    } else {
        "API"
    }
}

fn overview(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    let http = &snapshot.http;
    let rest = requests(frame, area, http);
    aggregate(frame, row(rest, 0), "LAN RTT", snapshot.lan_ms);
    aggregate(frame, row(rest, 1), source(snapshot), snapshot.rtt_ms);
    if rest.height > 2 && !http.last_problem.is_empty() {
        let problem = format!("Last: {}", clean(&http.last_problem));
        line(frame, row(rest, 2), problem, CORAL);
    }
    if rest.height > 3 {
        prices(frame, row(rest, 3), http);
    }
}

pub(super) fn caption(block: Block<'static>, snapshot: &Snapshot) -> Block<'static> {
    let requested = snapshot.transport.requested.label();
    let actual = if show_pass(snapshot.phase) {
        transport::observed(&snapshot.transport)
    } else {
        "--"
    };
    let label = format!(" HTTP {requested} → {actual} ");
    block.title(Line::from(label).fg(SKY).right_aligned())
}

// The original four sections fit in pairs at 24 rows, or together at 36.
fn pagination(height: u16, snapshot: &Snapshot, state: &State) -> (usize, usize) {
    if !show_pass(snapshot.phase) || !state.expanded {
        return (1, 1);
    }
    let sections = match height {
        0..19 => 4_usize,
        19..31 => 2,
        _ => 1,
    };
    let pages = transport::pages(height, &snapshot.transport);
    (sections, sections.saturating_add(pages))
}

fn section(frame: &mut Frame, area: Rect, snapshot: &Snapshot, page: (usize, usize)) {
    let stats = &snapshot.diagnostics;
    match page {
        (0, _) => {
            overview(frame, area, snapshot);
            if area.height >= 31 && area.width >= 48 {
                diagnostics::draw(frame, middle(area, 19, 0), stats);
            }
        }
        (_, 2) => diagnostics::draw(frame, area, stats),
        (1, _) => {
            frame.render_widget(waits(&snapshot.http), area);
            frame.render_widget(outcomes(&snapshot.http, area), middle(area, 5, 0));
        }
        (2, _) => diagnostics::timings(frame, area, stats),
        _ => diagnostics::idle(frame, area, &stats.waits),
    }
}

pub(super) fn draw(
    frame: &mut Frame,
    area: Rect,
    block: Block<'static>,
    (snapshot, state): (&Snapshot, &State),
) {
    let inner = block.inner(area);
    let (sections, pages) = pagination(inner.height, snapshot, state);
    let page = state.page_index(pages);
    frame.render_widget(summary(block, area.width, snapshot, (page, pages)), area);
    if !show_pass(snapshot.phase) {
        aggregate(frame, row(inner, 0), "LAN RTT", snapshot.lan_ms);
        line(frame, row(inner, 1), "No active pass", MUTED);
    } else if page < sections {
        section(frame, inner, snapshot, (page, sections));
    } else {
        let offset = page.saturating_sub(sections);
        transport::draw(frame, inner, &snapshot.transport, offset);
    }
}
