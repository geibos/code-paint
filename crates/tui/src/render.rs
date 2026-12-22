mod dialogs;
mod flow;
mod network;
mod performance;

use core::time::Duration;
use std::borrow::Cow;

use catppuccin::{Color, PALETTE};
use model::{Node, Phase, Snapshot, WINDOW};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Style, Stylize as _},
    text::{Line, Span},
    widgets::{Block, BorderType, Gauge, Paragraph, Row, Sparkline, Table, Wrap},
};

use crate::input::{Page, State, painter, panels};

const INK: Color = PALETTE.mocha.colors.base;
const RULE: Color = PALETTE.mocha.colors.surface2;
const FIELD: Color = PALETTE.mocha.colors.surface0;
const TEXT: Color = PALETTE.mocha.colors.text;
const MUTED: Color = PALETTE.mocha.colors.subtext0;
const MINT: Color = PALETTE.mocha.colors.teal;
const SKY: Color = PALETTE.mocha.colors.sky;
const IRIS: Color = PALETTE.mocha.colors.mauve;
const GOLD: Color = PALETTE.mocha.colors.yellow;
const CORAL: Color = PALETTE.mocha.colors.red;
const GRID_WIDTH: u16 = 78;

pub(crate) const fn too_small(area: Rect) -> bool {
    area.width < 50 || area.height < 15
}

fn clean(text: &str) -> Cow<'_, str> {
    if text.chars().any(char::is_control) {
        Cow::Owned(text.replace(char::is_control, " "))
    } else {
        Cow::Borrowed(text)
    }
}

fn clock(elapsed: Option<f64>) -> String {
    let Some(duration) = elapsed.and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
    else {
        return "--".into();
    };
    let secs = duration.as_secs();
    format!(
        "{:02}:{:02}:{:02}",
        secs.div_euclid(3600),
        secs.div_euclid(60).rem_euclid(60),
        secs.rem_euclid(60)
    )
}

fn percent(part: usize, total: usize) -> String {
    if total == 0 {
        return "--".into();
    }
    let pct = part
        .saturating_mul(1000)
        .checked_div(total)
        .unwrap_or_default();
    if pct.rem_euclid(10) == 0 {
        format!("{}%", pct.div_euclid(10))
    } else {
        format!("{}.{}%", pct.div_euclid(10), pct.rem_euclid(10))
    }
}

fn rate(speed: f64) -> String {
    if speed >= 1_000_000.0 {
        format!("{:.1}M", speed / 1_000_000.0)
    } else if speed >= 1000.0 {
        format!("{:.1}k", speed / 1000.0)
    } else {
        format!("{speed:.1}")
    }
}

fn phase(snapshot: &Snapshot) -> &'static str {
    let active = |node: &Node| node.connected && (node.job_active || node.busy);
    match snapshot.phase {
        Phase::Idle if !snapshot.coordinator && snapshot.nodes.first().is_some_and(active) => {
            "Running"
        }
        Phase::Idle => "Idle",
        Phase::Calibrating => "Calibrating",
        Phase::Preparing => "Preparing",
        Phase::Ready => "Ready",
        Phase::Running => "Running",
        Phase::Paused => "Paused",
        Phase::Stopped => "Stopped",
        Phase::Finished => "Finished",
        Phase::Conflict => "Conflict",
    }
}

fn row(area: Rect, offset: u16) -> Rect {
    Rect::new(
        area.x,
        area.y.saturating_add(offset),
        area.width,
        u16::from(offset < area.height),
    )
}

fn line<'text>(frame: &mut Frame, area: Rect, text: impl Into<Line<'text>>, color: Color) {
    if !area.is_empty() {
        frame.render_widget(text.into().fg(color), area);
    }
}

fn panel(title: &str, tint: Color, border: Color) -> Block<'static> {
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(Style::new().fg(border.into()))
        .title(format!(" {title} ").fg(tint).bold())
}

fn mode(snapshot: &Snapshot, state: &State) -> (&'static str, Color) {
    if !snapshot.coordinator {
        return ("Worker", SKY);
    }
    let draft = snapshot.phase == Phase::Idle && !snapshot.resumable;
    let dry = if draft {
        state.request.dry_run
    } else {
        snapshot.dry_run
    };
    if snapshot.dry_only || dry {
        ("Dry Run", GOLD)
    } else {
        ("Live", CORAL)
    }
}

fn compact(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) {
    let shortcut = if state.edit.is_some() { "Ctrl+C" } else { "q" };
    let prompt = format!("Resize to 50×15 • {shortcut} quit");
    line(frame, row(area, 0), prompt, GOLD);
    if state.edit.is_none() && snapshot.coordinator {
        if snapshot.phase == Phase::Running {
            line(frame, row(area, 1), "p Pause all   x Stop all", MINT);
        }
        if snapshot.phase == Phase::Paused {
            line(frame, row(area, 1), "x Stop all", MINT);
        }
    }
}

pub(crate) fn draw(frame: &mut Frame, snapshot: &Snapshot, state: &State) {
    let area = frame.area();
    frame.render_widget(Block::default().bg(INK).fg(TEXT), area);
    if too_small(area) {
        compact(frame, area, snapshot, state);
        return;
    }
    header(frame, area, snapshot, state);
    let main = Rect::new(
        area.x,
        area.y.saturating_add(1),
        area.width,
        area.height.saturating_sub(3),
    );
    dashboard(frame, main, snapshot, state);
    status(frame, area, snapshot, state);
    if state.page != Page::Dashboard || state.edit.is_some() {
        dialogs::draw(frame, snapshot, state);
    }
}

fn header(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) {
    let (label, tint) = mode(snapshot, state);
    let role = if snapshot.coordinator {
        "Coordinator"
    } else {
        "Node"
    };
    let color = if snapshot.phase == Phase::Conflict {
        CORAL
    } else {
        TEXT
    };
    let title = Line::from(vec![
        " code-paint ".bg(MINT).fg(INK).bold(),
        format!("  {label}  ").fg(tint).bold(),
        phase(snapshot).fg(color).bold(),
        awake(snapshot),
        format!("  {role}  {}", clean(&snapshot.name)).fg(MUTED),
    ]);
    frame.render_widget(title, row(area, 0));
}

fn awake(snapshot: &Snapshot) -> Span<'static> {
    if snapshot.awake {
        "  Awake".fg(MINT)
    } else {
        "  Awake off".fg(MUTED)
    }
}

fn status(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) {
    let (message, color) = if state.notice.is_empty() {
        (&snapshot.status, MUTED)
    } else {
        (&state.notice, GOLD)
    };
    line(
        frame,
        row(area, area.height.saturating_sub(2)),
        clean(message),
        color,
    );
    line(
        frame,
        row(area, area.height.saturating_sub(1)),
        footer(snapshot, area.width, state.page),
        MINT,
    );
}

const fn running_keys(snapshot: &Snapshot, width: u16) -> &'static str {
    if snapshot.adding {
        " Esc Cancel add  p Pause all  x Stop all  q Quit"
    } else if width < 70 {
        "? Help q Quit p Pause x Stop o Add j Jobs z Expand"
    } else {
        " ? Help  q Quit  p Pause  x Stop  o Add  j Jobs  Tab Focus  z Expand"
    }
}

const fn applying_keys(phase: Phase) -> &'static str {
    if matches!(phase, Phase::Paused) {
        " Adding image  r Resume  x Stop all  q Quit"
    } else if matches!(phase, Phase::Running) {
        " Adding image  p Pause all  x Stop all  q Quit"
    } else {
        " Adding image  x Stop all  q Quit"
    }
}

fn footer(snapshot: &Snapshot, width: u16, page: Page) -> &'static str {
    if page == Page::Applying {
        return applying_keys(snapshot.phase);
    }
    match (snapshot.coordinator, snapshot.phase) {
        (false, _) => " ? Help  q Quit  Tab Focus  z Expand  c Calibrate",
        (true, Phase::Conflict) => " j Join as worker   q Quit",
        (true, Phase::Running) => running_keys(snapshot, width),
        (true, Phase::Paused) => " ? Help  q Quit  r Resume  x Stop  o New job  f Discard",
        (true, Phase::Preparing) => " ? Help  q Quit  Esc Cancel placement",
        (true, Phase::Calibrating) => " ? Help  q Quit  Tab Focus  z Expand",
        (true, Phase::Finished) if snapshot.unresolved > 0 => {
            " ? Help  q Quit  t Retry unresolved  f Finish  o Open"
        }
        _ if snapshot.resumable => " ? Help  q Quit  r Resume  f Discard  o New job  e Settings",
        _ => " ? Help  q Quit  o Open  i Path  e Settings  d Mode  n Name  Tab Focus  z Expand",
    }
}

fn dashboard(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) {
    if state.expanded || area.width < GRID_WIDTH || area.height < 21 {
        paint(frame, (area, state.focus), snapshot, state);
        return;
    }
    let visible =
        |number: &usize| !state.hidden.contains(number) && panels(snapshot).contains(number);
    let weights = panel_weights(snapshot);
    let groups: [&[usize]; 4] = [&[1, 2], &[3], &[4, 5], &[6]];
    let rows = groups
        .into_iter()
        .zip(weights)
        .filter(|(group, _)| group.iter().any(&visible));
    let sizes = rows.clone().map(|(_, weight)| Constraint::Fill(weight));
    let regions = Layout::vertical(sizes).split(area);
    for ((group, _), region) in rows.zip(regions.iter().copied()) {
        let mut shown = group.iter().copied().filter(&visible);
        let Some(first) = shown.next() else { continue };
        let left = split(frame, region, shown.next(), (snapshot, state));
        paint(frame, (left, first), snapshot, state);
    }
}

const fn panel_weights(snapshot: &Snapshot) -> [u16; 4] {
    if snapshot.coordinator {
        [7, 5, 6, 3]
    } else {
        [7, 8, 0, 6]
    }
}

fn split(
    frame: &mut Frame,
    area: Rect,
    second: Option<usize>,
    context: (&Snapshot, &State),
) -> Rect {
    let Some(number) = second else { return area };
    let [left, right] =
        Layout::horizontal([Constraint::Percentage(53), Constraint::Fill(1)]).areas(area);
    paint(frame, (right, number), context.0, context.1);
    left
}

const fn heading(snapshot: &Snapshot, number: usize) -> (&'static str, Color) {
    match number {
        1 if !snapshot.coordinator => ("1 Worker", MINT),
        1 => ("1 Job", MINT),
        2 => ("2 Compute", SKY),
        3 => ("3 Nodes · rolling avg H/s · active time", IRIS),
        4 => ("4 Network · ms", SKY),
        5 => ("5 Canvas", GOLD),
        _ => ("6 Event log · newest first · ↑↓", MINT),
    }
}

fn timeline(block: Block<'static>) -> Block<'static> {
    block
        .title_bottom(Line::from(" -60s ").fg(MUTED))
        .title_bottom(Line::from(" -30s ").centered().fg(MUTED))
        .title_bottom(Line::from(" now ").right_aligned().fg(MUTED))
}

fn panel_block(area: Rect, number: usize, snapshot: &Snapshot, focus: usize) -> Block<'static> {
    let (name, color) = heading(snapshot, number);
    let border = if number == focus { color } else { RULE };
    let base = panel(name, color, border);
    match number {
        1 if snapshot.coordinator => flow::job(base, area, snapshot),
        2 if snapshot.coordinator && network::show_pass(snapshot.phase) => timeline(
            performance::caption(base, area.width, &snapshot.performance),
        ),
        5 => timeline(network::caption(base, snapshot)),
        2 => timeline(base),
        3 if snapshot.coordinator => flow::strip(base, area, &snapshot.queues),
        _ => base,
    }
}

fn paint(frame: &mut Frame, (area, number): (Rect, usize), snapshot: &Snapshot, state: &State) {
    let block = panel_block(area, number, snapshot, state.focus);
    if number == 4 {
        network::draw(frame, area, block, (snapshot, state));
        return;
    }
    let inner = block.inner(area);
    frame.render_widget(block, area);
    match number {
        1 if !snapshot.coordinator => worker(frame, inner, snapshot),
        1 => job(frame, inner, snapshot),
        2 => {
            compute(frame, inner, snapshot);
            let plot = performance::draw(frame, middle(inner, 3, 0), snapshot, state);
            graph(frame, plot, &snapshot.compute_history, SKY);
        }
        3 => nodes(frame, inner, snapshot, state),
        5 => canvas(frame, inner, snapshot),
        _ => logs(frame, inner, snapshot, state),
    }
}

fn worker(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    if let Some(local) = snapshot.nodes.first() {
        worker_activity(frame, area, local);
    }
    let latency = format!("LAN p50/p95/p99  {} ms", latency(snapshot.lan_ms));
    let elapsed = clock(Some(snapshot.elapsed));
    let timer = format!("Elapsed {elapsed}   Reconnects {}", snapshot.reconnects);
    line(frame, row(area, 3), latency, SKY);
    line(frame, row(area, 4), timer, MUTED);
}

fn worker_activity(frame: &mut Frame, area: Rect, node: &Node) {
    let mut summary = Line::from(node_status(node));
    if node.connected {
        let active = active_time(node);
        summary.push_span(format!("   Active {active}   Slots {}", slots(node)));
        let (cpu, gpu) = (rate(node.cpu_hps), rate(node.gpu_hps));
        let sources = format!("Avg CPU {cpu}   GPU {gpu} H/s");
        line(frame, row(area, 1), sources, TEXT);
        flow::forecast(frame, row(area, 2), node);
    }
    line(frame, row(area, 0), summary, TEXT);
}

fn gauge(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    let done = percent(snapshot.passed, snapshot.total);
    let ratio = snapshot
        .passed
        .saturating_mul(100)
        .checked_div(snapshot.total)
        .unwrap_or_default()
        .min(100);
    let progress = format!("Progress {done}  ETA {}", clock(snapshot.eta));
    let widget = Gauge::default()
        .percent(u16::try_from(ratio).unwrap_or_default())
        .gauge_style(Style::new().fg(MINT.into()).bg(INK.into()))
        .label(progress);
    frame.render_widget(widget, row(area, 0));
}

fn job(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    gauge(frame, area, snapshot);
    let (count, total) = (snapshot.passed, snapshot.total);
    let pass = format!("Passed {count}/{total}  Skipped {}", snapshot.matched);
    let elapsed = clock(Some(snapshot.elapsed));
    let receipts = format!("Accepted {}  Elapsed {elapsed}", snapshot.accepted);
    board_status(frame, row(area, 1), snapshot);
    line(frame, row(area, 2), pass, TEXT);
    line(frame, row(area, 3), receipts, TEXT);
    line(frame, row(area, 4), job_title(snapshot), MINT);
    if area.width == frame.area().width.saturating_sub(2) && area.height >= 10 {
        flow::queues(frame, middle(area, 5, 0), snapshot);
    }
}

fn job_title(snapshot: &Snapshot) -> String {
    let author = clean(painter(snapshot));
    let description = clean(&snapshot.job);
    if snapshot.phase == Phase::Running && !snapshot.images.is_empty() {
        format!(
            "j Jobs: {}  locked {author}  {description}",
            snapshot.images.len()
        )
    } else if snapshot.job.is_empty() {
        "o Open image   i Path   e Settings".into()
    } else {
        format!("{author}  {description}")
    }
}

fn board_status(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    let board = percent(snapshot.on_board, snapshot.total);
    let (stale, tint) = if snapshot.synced {
        ("", SKY)
    } else {
        (" stale", GOLD)
    };
    let live = format!(
        "On board {}/{} {board}{stale}  Unresolved {}",
        snapshot.on_board, snapshot.total, snapshot.unresolved
    );
    line(frame, area, live, tint);
}

fn compute(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    let (mut cpu, mut gpu, mut calibrated) = (0.0, 0.0, 0.0);
    for node in snapshot.nodes.iter().filter(|node| node.connected) {
        cpu += node.cpu_hps;
        gpu += node.gpu_hps;
        calibrated += node.profile.cpu_hps + node.profile.gpu_hps;
    }
    let measured = rate(calibrated);
    let total = format!("Avg {} H/s   Cal. {measured} H/s", rate(cpu + gpu));
    let sources = format!("CPU {}   GPU {} H/s", rate(cpu), rate(gpu));
    let capacity = if snapshot.estimated_ps > 0.0 {
        format!("{:.2} px/s", snapshot.estimated_ps)
    } else {
        "--".into()
    };
    line(frame, row(area, 0), total, SKY);
    line(frame, row(area, 1), sources, TEXT);
    line(frame, row(area, 2), format!("Capacity {capacity}"), MUTED);
}

const fn middle(area: Rect, top: u16, bottom: u16) -> Rect {
    let height = area.height.saturating_sub(top).saturating_sub(bottom);
    Rect::new(area.x, area.y.saturating_add(top), area.width, height)
}

fn graph(frame: &mut Frame, plot: Rect, history: &[u64], color: Color) {
    if plot.is_empty() {
        return;
    }
    if history.is_empty() {
        line(frame, row(plot, 0), "Waiting for samples", MUTED);
        return;
    }
    let width = usize::from(plot.width);
    let samples = history
        .get(history.len().saturating_sub(SECONDS)..)
        .unwrap_or_default();
    let maximum = samples.iter().copied().max().unwrap_or_default();
    // Keep even a small nonzero sample visible at the chart's 1/8-cell resolution.
    let tick = maximum.div_ceil(u64::from(plot.height).saturating_mul(8));
    let bars = (0..width).map(|column| match peak(samples, column, width) {
        0 => 0,
        sample => sample.max(tick),
    });
    let chart = Sparkline::default().fg(color).data(bars).max(maximum);
    frame.render_widget(chart, plot);
}

const SECONDS: usize = 60;

// Each column covers one or more whole seconds. Repeat a second on wide plots,
// take the peak on narrow ones, and leave missing history blank on the left.
fn peak(samples: &[u64], column: usize, width: usize) -> u64 {
    let pad = SECONDS.saturating_sub(samples.len());
    let start = column.saturating_mul(SECONDS).div_euclid(width);
    let end = column
        .saturating_add(1)
        .saturating_mul(SECONDS)
        .div_euclid(width);
    let range = start.saturating_sub(pad)..end.max(start.saturating_add(1)).saturating_sub(pad);
    samples
        .get(range)
        .and_then(|slice| slice.iter().max())
        .copied()
        .unwrap_or_default()
}

fn latency(samples: [f64; 3]) -> String {
    let [median, p95, p99] = samples;
    if p99 <= 0.0 {
        "--".into()
    } else {
        format!("{median:.1} / {p95:.1} / {p99:.1}")
    }
}

fn sync_status(snapshot: &Snapshot) -> &str {
    if snapshot.synced {
        "Synced"
    } else if snapshot.phase == Phase::Running && !snapshot.sync_detail.is_empty() {
        &snapshot.sync_detail
    } else {
        "Stale"
    }
}

fn canvas_rate(snapshot: &Snapshot) -> String {
    let sync = sync_status(snapshot);
    let kind = if snapshot.dry_run || snapshot.dry_only {
        "Simulated"
    } else {
        "Accepted"
    };
    let mut speed = format!("{kind} {:.2} px/s  {sync}", snapshot.accepted_ps);
    if snapshot.synced && snapshot.phase == Phase::Running && !snapshot.sync_detail.is_empty() {
        speed.push_str(" · ");
        speed.push_str(&snapshot.sync_detail);
    }
    speed
}

fn canvas(frame: &mut Frame, area: Rect, snapshot: &Snapshot) {
    let speed = canvas_rate(snapshot);
    let (width, height, bits) = (snapshot.width, snapshot.height, snapshot.bits);
    let board = format!("{width}×{height}  {bits} bits  {} KiB", snapshot.kib);
    let reads = format!(
        "Reads {}  Deferred {}",
        snapshot.refreshes, snapshot.deferred
    );
    line(frame, row(area, 0), speed, GOLD);
    line(frame, row(area, 1), format!("{board}  {reads}"), TEXT);
    line(frame, row(area, 2), clean(&snapshot.endpoint), MUTED);
    graph(frame, middle(area, 3, 0), &snapshot.accepted_history, GOLD);
}

type Column = (&'static str, Constraint);
const COLUMNS: [Column; 11] = [
    ("Node / ID", Constraint::Fill(1)),
    ("State", Constraint::Length(7)),
    ("CPU H/s", Constraint::Length(7)),
    ("GPU H/s", Constraint::Length(7)),
    ("Active", Constraint::Length(6)),
    ("Slots", Constraint::Length(5)),
    ("Reserve", Constraint::Length(8)),
    ("Wait for", Constraint::Length(9)),
    ("Σ H/s", Constraint::Length(7)),
    ("RTT ms", Constraint::Length(6)),
    ("Max", Constraint::Length(3)),
];

fn nodes(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) {
    if snapshot.nodes.is_empty() {
        line(frame, row(area, 0), "Waiting for node reports", MUTED);
        return;
    }
    let available = if state.focus == 3 && state.node != 0 {
        network::peer(frame, area, snapshot, state.node)
    } else {
        area
    };
    let (columns, footer) = node_layout(available);
    let table = middle(available, 0, footer);
    frame.render_widget(node_table(table, columns, snapshot, state), table);
    if footer > 0
        && let Some(node) = snapshot.nodes.get(state.node)
    {
        if columns == 6 {
            flow::forecast(frame, row(available, table.height), node);
        }
        details(frame, available, node);
    }
}

const fn node_layout(area: Rect) -> (usize, u16) {
    // Keep nine cells for the node name and one gap between adjacent columns.
    let columns = match area.width {
        0..65 => 6,
        65..84 => 8,
        _ => COLUMNS.len(),
    };
    let footer = match (area.height, columns) {
        (0..5, _) => 0,
        (_, 6) => 3,
        _ => 2,
    };
    (columns, footer)
}

fn node_table(table: Rect, columns: usize, snapshot: &Snapshot, state: &State) -> Table<'static> {
    let visible = usize::from(table.height.saturating_sub(1));
    let skip = state.node.saturating_add(1).saturating_sub(visible);
    let reports = snapshot.nodes.iter().enumerate().skip(skip).take(visible);
    let layout = COLUMNS.into_iter().take(columns);
    let rows =
        reports.map(|(index, node)| node_row(node, columns).style(node_style(node, index, state)));
    let heading = Row::new(layout.clone().map(|(title, _)| title))
        .fg(IRIS)
        .bold();
    let widths = layout.map(|(_, width)| width);
    Table::new(rows, widths).header(heading)
}

fn node_status(node: &Node) -> Span<'static> {
    if !node.connected {
        "offline".fg(CORAL)
    } else if node.busy {
        "busy".fg(MINT)
    } else if node.job_active {
        "waiting".fg(GOLD)
    } else {
        "idle".fg(MUTED)
    }
}

fn active_time(node: &Node) -> String {
    let pct = node.utilization * 100.0;
    if pct > 0.0 && pct < 1.0 {
        "<1%".into()
    } else if pct > 99.0 && pct < 100.0 {
        ">99%".into()
    } else {
        format!("{pct:.0}%")
    }
}

fn slots(node: &Node) -> String {
    format!("{}/{WINDOW}", node.inflight)
}

fn node_style(node: &Node, index: usize, state: &State) -> Style {
    if state.node == index && state.focus == 3 {
        Style::new().bg(FIELD.into()).fg(IRIS.into()).bold()
    } else if node.connected {
        Style::new().fg(TEXT.into())
    } else {
        Style::new().fg(MUTED.into())
    }
}

fn node_row(node: &Node, columns: usize) -> Row<'static> {
    let short: String = node.id.chars().take(6).collect();
    let name = format!("{} {}", clean(&node.name), clean(&short));
    let identity = [Span::raw(name), node_status(node)];
    if !node.connected {
        return Row::new(identity);
    }
    let rates = [
        rate(node.cpu_hps),
        rate(node.gpu_hps),
        active_time(node),
        slots(node),
    ];
    let forecast = (columns >= 8).then(|| flow::metrics(node));
    let extra = (columns == COLUMNS.len()).then(|| extra_metrics(node));
    let cells = identity
        .into_iter()
        .chain(rates.map(Span::raw))
        .chain(forecast.into_iter().flatten())
        .chain(extra.into_iter().flatten().map(Span::raw));
    Row::new(cells)
}

fn extra_metrics(node: &Node) -> [String; 3] {
    let rtt = network::millis(u64::from(node.rtt_ms > 0.0), node.rtt_ms);
    [
        rate(node.cpu_hps + node.gpu_hps),
        rtt,
        node.capacity.to_string(),
    ]
}

fn details(frame: &mut Frame, area: Rect, node: &Node) {
    let profile = &node.profile;
    let device = clean(&profile.device);
    let (cpu, gpu) = (rate(profile.cpu_hps), rate(profile.gpu_hps));
    let threads = profile.threads;
    let description =
        format!("{threads} threads • {device} • Calibrated CPU {cpu} / GPU {gpu} H/s");
    let hint = profile.warning.as_deref().unwrap_or(&node.id);
    let color = if profile.warning.is_some() {
        GOLD
    } else {
        MUTED
    };
    let last = area.height.saturating_sub(1);
    line(frame, row(area, last.saturating_sub(1)), description, SKY);
    line(frame, row(area, last), clean(hint), color);
}

fn drops(frame: &mut Frame, area: Rect, snapshot: &Snapshot, state: &State) -> Rect {
    if !state.expanded || snapshot.drops.is_empty() {
        return area;
    }
    let total = snapshot.drops.len();
    let first = state.drop_offset.saturating_add(1);
    let title = format!("Recent drops · {first}/{total} · PgUp/PgDn");
    line(frame, row(area, 0), title, GOLD);
    let height = area.height.div_euclid(2);
    let recent = snapshot.drops.iter().rev().skip(state.drop_offset);
    let rows: Vec<_> = recent.map(|drop| Line::from(clean(drop))).collect();
    let list = Paragraph::new(rows).wrap(Wrap { trim: false });
    let bounds = middle(
        area,
        1,
        area.height.saturating_sub(height.saturating_add(1)),
    );
    frame.render_widget(list, bounds);
    middle(area, height.saturating_add(1), 0)
}

fn logs(frame: &mut Frame, bounds: Rect, snapshot: &Snapshot, state: &State) {
    let area = drops(frame, bounds, snapshot, state);
    if snapshot.logs.is_empty() {
        line(frame, row(area, 0), clean(&snapshot.status), MUTED);
        return;
    }
    // Anchor the selected entry at the top so wrapped older messages never
    // push its duration or cause out of the viewport.
    let lines: Vec<_> = snapshot
        .logs
        .iter()
        .rev()
        .skip(state.log_offset)
        .take(usize::from(area.height))
        .map(|message| Line::from(vec!["│ ".fg(RULE), Span::raw(clean(message))]))
        .collect();
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), area);
}
