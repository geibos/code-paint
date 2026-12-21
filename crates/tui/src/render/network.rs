use core::iter::once;

use model::{HttpStats, Phase, RequestStats, Snapshot, Stage, StatusCounts};
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize as _,
    text::{Line, Span},
    widgets::{Block, Row, Table},
};

use super::{CORAL, GOLD, IRIS, MUTED, SKY, TEXT, clean, latency, line, middle, rate, row};

// Choosing a new destination changes dry_run before the old pass is cleared.
const fn show_pass(phase: Phase) -> bool {
    matches!(
        phase,
        Phase::Running | Phase::Paused | Phase::Stopped | Phase::Finished | Phase::Conflict
    )
}

fn totals(width: u16, snapshot: &Snapshot) -> String {
    let reconnects = format!("Reconnects {} ", snapshot.reconnects);
    if !show_pass(snapshot.phase) {
        return format!(" {reconnects}");
    }
    let (requests, queue) = (rate(snapshot.requests_ps), snapshot.queued);
    let (errors, conflicts) = (snapshot.errors, snapshot.conflicts);
    let mut footer = format!(" {requests} req/s Q {queue} ");
    let counts = if width >= 64 {
        format!(" Errors {errors}  Conflicts {conflicts}  ")
    } else {
        format!("Err {errors} Conf {conflicts} ")
    };
    for part in [counts, reconnects] {
        if footer.len().saturating_add(part.len()) <= usize::from(width.saturating_sub(2)) {
            footer.push_str(&part);
        }
    }
    footer
}

pub(super) fn summary(block: Block<'static>, area: Rect, snapshot: &Snapshot) -> Block<'static> {
    let http = &snapshot.http;
    let base = block.title_bottom(Line::from(totals(area.width, snapshot)).fg(MUTED));
    if snapshot.phase != Phase::Running || http.pricing.slots.limit == 0 {
        return base;
    }
    let stall = http.pricing_pressure * 100.0;
    let color = if stall > 0.0 { GOLD } else { MUTED };
    let reason = if area.width >= 54 { " (full GET)" } else { "" };
    base.title(
        Line::from(format!(" Price stall {stall:.1}%{reason} "))
            .right_aligned()
            .fg(color),
    )
}

type Operation<'pass> = (&'static str, &'pass RequestStats);
type Column = (&'static str, u16);

const fn operations(http: &HttpStats) -> [Operation<'_>; 4] {
    [
        ("GET price", &http.pricing),
        ("POST", &http.publish),
        ("GET config", &http.config),
        ("GET RGB", &http.board),
    ]
}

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

fn millis(stats: &RequestStats, duration: f64) -> String {
    if stats.total == 0 {
        "--".into()
    } else if duration > 0.0 && duration < 0.001 {
        "<0.001".into()
    } else if duration > 0.0 && duration < 0.1 {
        format!("{duration:.3}")
    } else if duration >= 1_000_000.0 {
        format!("{duration:.1e}")
    } else if duration >= 1000.0 {
        format!("{duration:.0}")
    } else {
        format!("{duration:.1}")
    }
}

fn compact(frame: &mut Frame, area: Rect, name: &'static str, stats: &RequestStats) {
    let [_, p95, _] = stats.service_ms;
    let mut request = Line::from(vec![
        format!("{name:<10}").fg(SKY),
        slots(stats.slots),
        format!("  {}/s", rate(stats.rate)).fg(TEXT),
    ]);
    let timing = format!("  p95 {}", millis(stats, p95));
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
    let rows =
        operations(http).map(|(name, stats)| Row::new(once(name.fg(SKY)).chain(cells(stats))));
    Table::new(rows, widths).header(header)
}

fn service(http: &HttpStats) -> Table<'static> {
    let columns = [
        ("Slots", 7),
        ("req/s", 6),
        ("p50", 6),
        ("p95", 6),
        ("p99", 6),
    ];
    table(http, "Service", columns, |stats| {
        let [median, p95, p99] = stats.service_ms;
        [
            slots(stats.slots),
            Span::raw(rate(stats.rate)),
            Span::raw(millis(stats, median)),
            Span::raw(millis(stats, p95)),
            Span::raw(millis(stats, p99)),
        ]
    })
}

fn waits(http: &HttpStats) -> Table<'static> {
    let columns = [("Start", 7), ("Delivery", 9), ("Total", 9), ("OK", 9)];
    table(http, "Wait p95", columns, |stats| {
        [
            Span::raw(millis(stats, stats.start_ms)),
            Span::raw(millis(stats, stats.delivery_ms)),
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
    let timing = latency(samples);
    let label = format!("{name} p50/p95/p99  {timing}");
    if label.len() <= usize::from(area.width) {
        line(frame, area, label, MUTED);
    } else {
        let [_, p95, _] = samples;
        line(frame, area, format!("{name} p95 {p95:.1}"), MUTED);
    }
}

const fn source(snapshot: &Snapshot) -> &'static str {
    if snapshot.dry_run || snapshot.dry_only {
        "Simulated"
    } else {
        "API"
    }
}

pub(super) fn draw(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    if !show_pass(snapshot.phase) {
        aggregate(frame, row(area, 0), "LAN", snapshot.lan_ms);
        line(frame, row(area, 1), "No active pass", MUTED);
        return;
    }
    let http = &snapshot.http;
    let rest = requests(frame, area, http);
    aggregate(frame, row(rest, 0), "LAN", snapshot.lan_ms);
    aggregate(frame, row(rest, 1), source(snapshot), snapshot.rtt_ms);
    if rest.height > 2 && !http.last_problem.is_empty() {
        let problem = format!("Last: {}", clean(&http.last_problem));
        line(frame, row(rest, 2), problem, CORAL);
    }
    if rest.height > 3 {
        prices(frame, row(rest, 3), http);
    }
}
