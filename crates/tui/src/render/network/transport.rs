use model::{ChannelStats, TransportStats};
use ratatui::{Frame, layout::Rect, style::Stylize as _, text::Line};

use super::{GOLD, IRIS, MUTED, OPERATIONS, SKY, TEXT, clean, line, row};

const HEADER: u16 = 6;

const fn channels(stats: &TransportStats) -> [&ChannelStats; 4] {
    [&stats.pricing, &stats.publish, &stats.config, &stats.board]
}

pub(super) fn observed(stats: &TransportStats) -> &'static str {
    let mut actual = channels(stats).into_iter().filter_map(|call| call.protocol);
    let Some(first) = actual.next() else {
        return "--";
    };
    if actual.any(|protocol| protocol != first) {
        "mixed"
    } else {
        first.label()
    }
}

pub(super) fn pages(height: u16, stats: &TransportStats) -> usize {
    let rows = channels(stats)
        .iter()
        .map(|call| call.failures.len())
        .sum::<usize>();
    rows.div_ceil(usize::from(height.saturating_sub(HEADER)).max(1))
        .max(1)
}

fn versions(frame: &mut Frame, area: Rect, stats: &TransportStats) {
    let mode = stats.requested.label();
    let title = format!("HTTP requested {mode} · Last response");
    line(frame, row(area, 0), title, IRIS);
    let calls = OPERATIONS.into_iter().zip(channels(stats));
    for (index, (name, call)) in (1..).zip(calls) {
        let version = call.protocol.map_or_else(
            || "--".fg(MUTED),
            |protocol| format!("HTTP/{}", protocol.label()).fg(TEXT),
        );
        let label = Line::from(vec![format!("{name:<11}").fg(SKY), version]);
        line(frame, row(area, index), label, TEXT);
    }
}

pub(super) fn draw(frame: &mut Frame, area: Rect, stats: &TransportStats, page: usize) {
    versions(frame, area, stats);
    let mut failures = OPERATIONS
        .into_iter()
        .zip(channels(stats))
        .flat_map(|(name, call)| call.failures.iter().map(move |pair| (name, pair)))
        .peekable();
    let label = if failures.peek().is_none() {
        "Failures by cause  none"
    } else {
        "Failures by cause"
    };
    line(frame, row(area, 5), label, IRIS);
    let offset = page.saturating_mul(usize::from(area.height.saturating_sub(HEADER)));
    for (index, (name, (cause, count))) in (HEADER..area.height).zip(failures.skip(offset)) {
        let detail = format!("{name:<11}{:<16} {count}", clean(cause));
        line(frame, row(area, index), detail, GOLD);
    }
}
