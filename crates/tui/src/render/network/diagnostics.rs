use core::iter::once;

use model::{Diagnostics, JournalStats, WaitStats};
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize as _,
    text::{Line, Span},
    widgets::{Row, Table},
};

use super::{CORAL, GOLD, IRIS, MUTED, SKY, TEXT, count, line, middle, millis, row};

fn timing(name: &'static str, samples: u64, times: [f64; 3]) -> Row<'static> {
    let cells = times.map(|duration| Span::raw(millis(samples, duration)));
    Row::new(once(name.fg(SKY)).chain(cells))
}

fn percentiles(stats: &Diagnostics) -> Table<'static> {
    let events = stats.lan_events;
    let journal = &stats.journal;
    let transactions = journal.transactions;
    let label = Span::raw(format!("LAN events {}", count(events, 9)));
    let header = Row::new([label, Span::raw("p50"), Span::raw("p95"), Span::raw("p99")]);
    let rows = [
        timing("LAN queue", events, stats.lan_queue_ms),
        timing("LAN handler", events, stats.lan_handle_ms),
        timing("SQLite queue", transactions, journal.queue_ms),
        timing("SQLite service", transactions, journal.service_ms),
        timing("SQLite delivery", transactions, journal.delivery_ms),
    ];
    let widths = [20, 8, 8, 8].map(Constraint::Length);
    Table::new(rows, widths).header(header.fg(IRIS).bold())
}

fn batch(journal: &JournalStats) -> String {
    if journal.transactions == 0 {
        return "Rows --  last --  max --".into();
    }
    let rows = count(journal.rows, 12);
    format!(
        "Rows {rows}  last {}  max {}",
        journal.last_rows, journal.max_rows
    )
}

pub(super) fn timings(frame: &mut Frame, area: Rect, stats: &Diagnostics) {
    frame.render_widget(percentiles(stats), area);
    let journal = &stats.journal;
    let transactions = count(journal.transactions, 12);
    let failed = count(journal.failures, 12);
    let color = if journal.failures > 0 { CORAL } else { MUTED };
    let totals = Line::from(vec![
        format!("SQLite tx {transactions}  ").fg(SKY),
        format!("failed {failed}").fg(color),
    ]);
    line(frame, row(area, 6), totals, TEXT);
    line(frame, row(area, 7), batch(journal), TEXT);
}

fn seconds(duration: f64) -> String {
    if duration > 0.0 && duration < 0.01 {
        "<0.01".into()
    } else {
        format!("{duration:.2}")
    }
}

fn causes(labels: [&str; 3], times: [f64; 3]) -> Row<'static> {
    Row::new(labels.into_iter().zip(times).map(|(label, secs)| {
        let color = if secs > 0.0 { GOLD } else { MUTED };
        format!("{label} {}", seconds(secs)).fg(color)
    }))
}

fn breakdown(stats: &WaitStats) -> Table<'static> {
    let [price, sched, compute, verify, log, post, sync, tail] = stats.reasons;
    let residual = stats.waiting_secs - stats.reasons.iter().sum::<f64>();
    // Rounding the sum of seconds can leave a sub-nanosecond remainder.
    let unknown = if residual < 0.5e-9 { 0.0 } else { residual };
    let rows = [
        causes(["Pricing", "Scheduler", "Compute"], [price, sched, compute]),
        causes(["Verify", "Journal", "Publish"], [verify, log, post]),
        causes(["Sync", "Tail", "Unknown"], [sync, tail, unknown]),
    ];
    Table::new(rows, [Constraint::Length(15); 3])
}

pub(super) fn idle(frame: &mut Frame, area: Rect, stats: &WaitStats) {
    if stats.observed_secs == 0.0 {
        line(frame, row(area, 0), "Idle · last 60s  --", MUTED);
        return;
    }
    let waiting = seconds(stats.waiting_secs);
    let observed = seconds(stats.observed_secs);
    let title = format!("Idle · last 60s  {waiting}s of {observed}s observed");
    line(frame, row(area, 0), title, IRIS);
    frame.render_widget(breakdown(stats), middle(area, 1, 0));
}

pub(super) fn draw(frame: &mut Frame, area: Rect, stats: &Diagnostics) {
    timings(frame, area, stats);
    idle(frame, middle(area, 8, 0), &stats.waits);
}
