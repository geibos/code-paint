use model::{Node, Queues, Snapshot, Stage, WaitReason};
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize as _,
    text::{Line, Span},
    widgets::{Block, Row, Table},
};

use super::{GOLD, IRIS, MUTED, SKY, TEXT, line, middle, node_status, row, slots};

const fn reason(wait: WaitReason) -> Option<&'static str> {
    match wait {
        WaitReason::Unknown => None,
        WaitReason::Pricing => Some("pricing"),
        WaitReason::Scheduler => Some("scheduler"),
        WaitReason::Compute => Some("compute"),
        WaitReason::Verify => Some("verify"),
        WaitReason::Journal => Some("journal"),
        WaitReason::Publish => Some("publish"),
        WaitReason::Sync => Some("sync"),
        WaitReason::Tail => Some("tail"),
    }
}

const fn waiting(node: &Node) -> Option<&'static str> {
    if node.job_active && !node.busy {
        reason(node.wait_reason)
    } else {
        None
    }
}

fn reserve(node: &Node) -> String {
    format!("~{}ms", node.reserve_ms)
}

pub(super) fn metrics(node: &Node) -> [Span<'static>; 2] {
    if !node.job_active && !node.busy {
        return [Span::default(), Span::default()];
    }
    [
        reserve(node).fg(SKY),
        waiting(node).unwrap_or_default().fg(GOLD),
    ]
}

pub(super) fn forecast(frame: &mut Frame, area: Rect, node: &Node) {
    if !node.connected || !(node.job_active || node.busy) {
        return;
    }
    let mut summary = Line::from(format!("Reserve {}", reserve(node)).fg(SKY));
    if let Some(cause) = waiting(node) {
        summary.push_span(format!("  Wait: {cause}").fg(GOLD));
    }
    line(frame, area, summary, TEXT);
}

type Counter = (&'static str, Stage);

#[derive(Clone, Copy)]
enum Display {
    Used,
    WithLimit,
}

const fn stages(queues: &Queues) -> [Counter; 6] {
    [
        ("Pricing", queues.pricing),
        ("Ready", queues.ready),
        ("Compute", queues.computing),
        ("Verify", queues.verify),
        ("Journal", queues.journal),
        ("Publish", queues.publish),
    ]
}

fn occupancy((name, stage): Counter, display: Display) -> Span<'static> {
    let label = match display {
        Display::WithLimit => format!("{name} {}/{}", stage.used, stage.limit),
        Display::Used => format!("{name} {}", stage.used),
    };
    if stage.limit > 0 && stage.used >= stage.limit {
        label.fg(GOLD)
    } else {
        label.fg(TEXT)
    }
}

pub(super) fn job(block: Block<'static>, area: Rect, snapshot: &Snapshot) -> Block<'static> {
    let bordered = limit(block, snapshot.queues.reason);
    let Some(model::PaintLanes { initial, rework }) = snapshot.pass_paints else {
        return bordered;
    };
    if snapshot.phase == model::Phase::Idle {
        return bordered;
    }
    let required = " Pass OK: Initial 0  Rework 0 "
        .len()
        .saturating_add(extra_digits(initial))
        .saturating_add(extra_digits(rework));
    let caption = if required <= usize::from(area.width.saturating_sub(2)) {
        format!(" Pass OK: Initial {initial}  Rework {rework} ")
    } else {
        format!(" Pass OK: I {initial}  R {rework} ")
    };
    bordered.title_bottom(caption.fg(super::MINT))
}

fn limit(block: Block<'static>, wait: WaitReason) -> Block<'static> {
    let Some(cause) = reason(wait) else {
        return block;
    };
    let title = Line::from(format!(" Limit: {cause} "))
        .right_aligned()
        .fg(GOLD);
    block.title(title)
}

fn extra_digits(count: usize) -> usize {
    usize::try_from(count.checked_ilog10().unwrap_or(0)).unwrap_or(0)
}

fn strip_width(counters: &[Counter]) -> usize {
    counters.iter().fold(1, |width, (name, stage)| {
        // Leading space, label, space, first digits of each number and slash.
        width
            .saturating_add(name.len())
            .saturating_add(5)
            .saturating_add(extra_digits(stage.used))
            .saturating_add(extra_digits(stage.limit))
    })
}

pub(super) fn strip(block: Block<'static>, area: Rect, queues: &Queues) -> Block<'static> {
    if area.width < super::GRID_WIDTH || *queues == Queues::default() {
        return block;
    }
    // Keep the node rows even on a 24-line terminal. Drop denominators as a group.
    let width = usize::from(area.width.saturating_sub(2));
    let counters = stages(queues);
    let required = strip_width(&counters);
    let display = if required <= width {
        Display::WithLimit
    } else {
        Display::Used
    };
    let mut summary = strip_label(width.saturating_sub(required));
    for counter in counters {
        summary.push_span(" ");
        summary.push_span(occupancy(counter, display));
    }
    summary.push_span(" ");
    block.title_bottom(summary)
}

fn strip_label(space: usize) -> Line<'static> {
    let title = " Queues · px ".fg(IRIS).bold();
    if title.width() <= space {
        Line::from(title)
    } else {
        Line::default()
    }
}

fn local_summary(node: &Node) -> Line<'static> {
    Line::from(vec![
        "Local ".fg(MUTED),
        node_status(node),
        format!("  Slots {}  Reserve {}", slots(node), reserve(node)).fg(SKY),
    ])
}

fn queue_title(snapshot: &Snapshot) -> Line<'static> {
    if snapshot.phase != model::Phase::Running || snapshot.pass_paints.is_none() {
        return Line::from("Queues · pixels");
    }
    let model::PaintLanes { initial, rework } = snapshot.unpriced;
    Line::from(format!("Queues · px  Unpriced I:{initial} R:{rework}"))
}

pub(super) fn queues(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    if let Some(local) = snapshot.nodes.first()
        && local.connected
        && (local.job_active || local.busy)
    {
        line(frame, row(area, 0), local_summary(local), TEXT);
    }
    if snapshot.queues == Queues::default() {
        return;
    }
    line(frame, row(area, 1), queue_title(snapshot), IRIS);
    let cells = stages(&snapshot.queues);
    let (pairs, _) = cells.as_chunks::<2>();
    let rows = pairs
        .iter()
        .map(|pair| Row::new(pair.map(|stage| occupancy(stage, Display::WithLimit))));
    frame.render_widget(
        Table::new(rows, [Constraint::Fill(1); 2]),
        middle(area, 2, 0),
    );
}
