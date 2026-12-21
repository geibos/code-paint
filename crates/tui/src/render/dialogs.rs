use model::{Board, Candidate, Order, Preview, Request, Snapshot};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Style, Stylize as _},
    text::Line,
    widgets::{Block, Clear, List, ListItem, ListState, Paragraph, Wrap},
};
use tui_input::Input;

use super::{
    CORAL, GOLD, INK, IRIS, MINT, MUTED, RULE, SKY, TEXT, clean, clock, line, middle, panel,
    percent, row,
};
use crate::files::{Browser, Entry};
use crate::input::{Field, HELP, Page, State, recovery};

fn centered(area: Rect, size: (u16, u16)) -> Rect {
    let (width, height) = size;
    let left = area
        .x
        .saturating_add(area.width.saturating_sub(width).div_euclid(2));
    let top = area
        .y
        .saturating_add(area.height.saturating_sub(height).div_euclid(2));
    Rect::new(left, top, width.min(area.width), height.min(area.height))
}

fn popup(frame: &mut Frame, title: &str, size: (u16, u16), color: Color) -> Rect {
    let bounds = centered(frame.area(), size);
    frame.render_widget(Clear, bounds);
    frame.render_widget(Block::default().bg(INK).fg(TEXT), bounds);
    panel(frame, bounds, title, (color, color))
}

pub(super) fn draw(frame: &mut Frame, snapshot: &Snapshot, state: &State) {
    if let Some(field) = state.edit {
        editor(frame, state, field);
        return;
    }
    match state.page {
        Page::Dashboard => {}
        Page::Help => help(frame, state),
        Page::Browser => browser(frame, state),
        Page::Settings => settings(frame, snapshot, state),
        Page::Preview | Page::Confirm => {
            if let Some(preview) = &snapshot.preview {
                placement(frame, snapshot, state, preview);
            }
        }
        Page::Retry => retry(frame, snapshot),
        Page::Finish => finish(frame, snapshot),
    }
}

fn help(frame: &mut Frame, state: &State) {
    let area = popup(frame, "Keyboard · ↑↓ scroll · Esc close", (58, 18), MINT);
    for (index, shortcut) in (0..area.height).zip(HELP.iter().skip(state.help_offset)) {
        let color = if index < 9 { TEXT } else { SKY };
        line(frame, row(area, index), *shortcut, color);
    }
}

fn checkpoint(frame: &mut Frame, snapshot: &Snapshot, title: &str) -> Rect {
    let area = popup(frame, title, (84, 15), CORAL);
    // The saved job description includes its original painter. snapshot.author
    // can already be the nickname for the next job.
    let description = if snapshot.job.is_empty() {
        "Saved checkpoint"
    } else {
        &snapshot.job
    };
    let caption = Paragraph::new(clean(description)).wrap(Wrap { trim: false });
    frame.render_widget(caption, middle(area, 0, 6));
    let controls = middle(area, 7, 0);
    let target = format!("Target  {}", clean(&snapshot.endpoint));
    line(frame, row(controls, 0), target, SKY);
    controls
}

fn retry(frame: &mut Frame, snapshot: &Snapshot) {
    let area = checkpoint(frame, snapshot, "Live · Retry unresolved?");
    let count = format!("Publish {} unresolved pixels again?", snapshot.unresolved);
    line(frame, row(area, 1), count, GOLD);
    let warning = "A previous write may already have succeeded.";
    line(frame, row(area, 2), warning, CORAL);
    line(
        frame,
        row(area, 4),
        "Enter / Esc  No       y  Retry Live",
        MINT,
    );
}

fn finish(frame: &mut Frame, snapshot: &Snapshot) {
    let mode = if snapshot.dry_run { "Dry Run" } else { "Live" };
    let title = format!("{mode} · Finish and clear checkpoint?");
    let area = checkpoint(frame, snapshot, &title);
    let (passed, total) = (snapshot.passed, snapshot.total);
    let remaining = total.saturating_sub(passed);
    let progress = if total == 0 {
        "Progress unavailable".into()
    } else {
        format!("{passed}/{total} passed   {remaining} remaining")
    };
    let unresolved = format!("Unresolved: {}", snapshot.unresolved);
    line(frame, row(area, 1), progress, GOLD);
    line(frame, row(area, 2), unresolved, TEXT);
    let warning = "Resume will be unavailable.";
    line(frame, row(area, 3), warning, CORAL);
    line(frame, row(area, 5), "Enter / Esc  No       y  Finish", MINT);
}

fn hint(frame: &mut Frame, area: Rect, state: &State, default: &str) {
    let last = row(area, area.height.saturating_sub(1));
    if state.notice.is_empty() {
        line(frame, last, default, MINT);
    } else {
        line(frame, last, clean(&state.notice), CORAL);
    }
}

const fn field_help(field: Field) -> (&'static str, &'static str) {
    match field {
        Field::Path => ("Image path", "PNG, JPEG or folder. Relative paths use cwd."),
        Field::Name => ("Nickname", "1-16 ASCII letters, digits, spaces or _ . -"),
        Field::Width => (
            "Width in pixels",
            "Height scales to fit. Blank = original size.",
        ),
        Field::Height => (
            "Height in pixels",
            "Width scales to fit. Blank = original size.",
        ),
        Field::Position => ("Top left · X,Y", "Origin 0,0. Leave blank for Auto."),
    }
}

fn editor(frame: &mut Frame, state: &State, field: Field) {
    let (title, description) = field_help(field);
    let area = popup(frame, title, (82, 7), SKY);
    line(frame, row(area, 0), description, MUTED);
    input_line(frame, row(area, 2), &state.input);
    hint(
        frame,
        area,
        state,
        "Enter Apply   Ctrl+U Clear   Esc Cancel",
    );
}

fn input_line(frame: &mut Frame, area: Rect, input: &Input) {
    let last = area.width.saturating_sub(1);
    let scroll = input.visual_scroll(usize::from(last));
    let offset = u16::try_from(scroll).unwrap_or_default();
    let column = u16::try_from(input.visual_cursor().saturating_sub(scroll)).unwrap_or_default();
    let widget = Paragraph::new(clean(input.value()))
        .bg(RULE)
        .scroll((0, offset));
    frame.render_widget(widget, area);
    frame.set_cursor_position((area.x.saturating_add(column.min(last)), area.y));
}

fn browser(frame: &mut Frame, state: &State) {
    let picker = &state.browser;
    let area = popup(frame, "Open image · PNG / JPEG", (92, 32), SKY);
    let folder = picker.cwd.to_string_lossy();
    line(frame, row(area, 0), clean(&folder), SKY);
    files(frame, middle(area, 1, 3), picker);
    let controls = "↑↓ Select  ← Parent  Home/End  PgUp/PgDn";
    let stat = row(area, area.height.saturating_sub(3));
    line(frame, stat, count(picker), GOLD);
    line(
        frame,
        row(area, area.height.saturating_sub(2)),
        controls,
        MUTED,
    );
    hint(frame, area, state, "Enter Open   i Type path   Esc Cancel");
}

fn count(picker: &Browser) -> String {
    if picker.truncated {
        return "Scan limit reached. Use i for a direct path.".into();
    }
    let hidden = if picker.hidden { "on" } else { "off" };
    format!(
        "{} entries    . Hidden: {hidden}    r Refresh",
        picker.entries.len()
    )
}

fn files(frame: &mut Frame, area: Rect, picker: &Browser) {
    let height = usize::from(area.height);
    let skip = picker.selected.saturating_add(1).saturating_sub(height);
    let rows = picker.entries.iter().skip(skip).take(height).map(file_row);
    let index = picker.selected.saturating_sub(skip);
    let mut selection = ListState::default().with_selected(Some(index));
    let highlight = Style::new().bg(MINT).fg(INK).bold();
    let list = List::new(rows)
        .highlight_symbol("› ")
        .highlight_style(highlight);
    frame.render_stateful_widget(list, area, &mut selection);
}

fn file_row(file: &Entry) -> ListItem<'static> {
    let name = file.name.to_string_lossy();
    let (prefix, color) = if file.directory {
        ("   <DIR>".into(), SKY)
    } else {
        (format!("{:>6} K", file.size.div_ceil(1024)), TEXT)
    };
    ListItem::new(format!("{prefix}  {}", clean(&name))).fg(color)
}

fn settings(frame: &mut Frame, snapshot: &Snapshot, state: &State) {
    let draft = &state.request;
    let area = popup(frame, "Job settings", (78, 16), IRIS);
    line(frame, row(area, 0), "o Browse    i Type path", SKY);
    let path = draft.path.to_string_lossy();
    line(frame, row(area, 1), clean(&path), TEXT);
    let fields = options(snapshot, draft);
    for (offset, text) in (3..=7).zip(fields) {
        let color = if offset == 7 { GOLD } else { TEXT };
        line(frame, row(area, offset), text, color);
    }
    let safety = "Preview never publishes pixels.";
    line(frame, row(area, 9), safety, MUTED);
    if snapshot.resumable {
        let warning = "Starting a new job replaces the checkpoint.";
        line(frame, row(area, 10), warning, CORAL);
    }
    hint(frame, area, state, "Enter Prepare preview    Esc Back");
}

fn options(snapshot: &Snapshot, draft: &Request) -> [String; 5] {
    let scale = match (draft.width, draft.height) {
        (Some(width), _) => format!("{width} × auto"),
        (_, Some(height)) => format!("auto × {height}"),
        _ => "Original".into(),
    };
    let position = draft.position.map_or_else(
        || "Auto · suggest locations".into(),
        |(left, top)| format!("{left},{top}"),
    );
    let order = order_name(draft.order);
    let name = nickname(snapshot);
    let mode = mode_name(snapshot, draft);
    [
        format!("w/h   Width / height    {scale}"),
        format!("p/a   X,Y / Auto        {position}"),
        format!("r     Order             {order}"),
        format!("n     Nickname          {name}"),
        format!("d     Mode              {mode}"),
    ]
}

fn nickname(snapshot: &Snapshot) -> &str {
    if snapshot.author.is_empty() {
        "Not set"
    } else {
        &snapshot.author
    }
}

const fn order_name(order: Order) -> &'static str {
    match order {
        Order::Progressive => "Progressive",
        Order::Scanline => "Scanline",
        Order::Random => "Random",
        Order::Center => "Center",
    }
}

const fn mode_name(snapshot: &Snapshot, draft: &Request) -> &'static str {
    if snapshot.dry_only {
        "Dry Run · locked"
    } else if draft.dry_run {
        "Dry Run · simulation"
    } else {
        "Live · preview first"
    }
}

fn placement(frame: &mut Frame, snapshot: &Snapshot, state: &State, preview: &Preview) {
    let (mode, color) = if preview.request.dry_run {
        ("Dry Run", SKY)
    } else {
        ("Live", GOLD)
    };
    let title = preview_title(state, mode, preview.candidates.len());
    let area = popup(frame, &title, (128, 48), color);
    let Some(candidate) = preview.candidates.get(state.candidate) else {
        let warning = "No placements. Set X,Y manually.";
        line(frame, row(area, 0), warning, GOLD);
        hint(frame, area, state, "e Settings   Esc Cancel");
        return;
    };
    target(frame, area, snapshot, (preview, candidate));
    estimate(frame, area, candidate, snapshot.estimated_ps);
    compare(frame, middle(area, 5, 3), candidate, state);
    decision(frame, area, state, (snapshot, mode));
}

fn preview_title(state: &State, mode: &str, count: usize) -> String {
    let action = if state.page == Page::Confirm {
        "Confirm"
    } else {
        "Preview"
    };
    let number = state.candidate.saturating_add(1);
    format!("{action} · {mode} · {number}/{count}")
}

fn target(frame: &mut Frame, area: Rect, snapshot: &Snapshot, choice: (&Preview, &Candidate)) {
    let (preview, candidate) = choice;
    let endpoint = destination(snapshot, preview);
    let coordinates = location(snapshot, preview, candidate);
    let (matched, total) = (candidate.matched, candidate.total);
    let left = total.saturating_sub(matched);
    let ratio = percent(matched, total);
    let summary = format!("Matched {matched}/{total} ({ratio})   {left} left");
    let target_label = format!("Target  {}", clean(endpoint));
    line(frame, row(area, 0), target_label, TEXT);
    line(frame, row(area, 1), clean(&coordinates), TEXT);
    line(frame, row(area, 2), summary, MINT);
    let warning = if preview.heat_known {
        "Snapshot estimate • costs may change"
    } else {
        "Heat unavailable • base cost only"
    };
    line(frame, row(area, 4), warning, MUTED);
}

fn destination<'source>(snapshot: &'source Snapshot, preview: &Preview) -> &'source str {
    if preview.request.dry_run {
        "Local simulation"
    } else {
        &snapshot.endpoint
    }
}

fn location(snapshot: &Snapshot, preview: &Preview, candidate: &Candidate) -> String {
    let name = if recovery(snapshot) {
        "Saved author"
    } else {
        nickname(snapshot)
    };
    let (width, height) = (preview.width, preview.height);
    format!(
        "{name}   {width}×{height} at {},{}",
        candidate.x, candidate.y
    )
}

fn estimate(frame: &mut Frame, area: Rect, candidate: &Candidate, capacity: f64) {
    let seconds = (capacity > 0.0).then(|| candidate.cost / capacity);
    let eta = clock(seconds);
    let label = format!("Cost ≈ {:.1} base px   ETA {eta}", candidate.cost);
    line(frame, row(area, 3), label, GOLD);
}

fn compare(frame: &mut Frame, area: Rect, candidate: &Candidate, state: &State) {
    if state.background {
        thumbnail(frame, area, "Background", &candidate.background);
        return;
    }
    if area.width < 74 {
        thumbnail(frame, area, "Composite", &candidate.preview);
        return;
    }
    let [before, after] =
        Layout::horizontal([Constraint::Fill(1), Constraint::Fill(1)]).areas(area);
    thumbnail(frame, before, "Background", &candidate.background);
    thumbnail(frame, after, "Composite", &candidate.preview);
}

fn decision(frame: &mut Frame, area: Rect, state: &State, context: (&Snapshot, &str)) {
    let (snapshot, mode) = context;
    let resume = recovery(snapshot);
    let verb = if resume { "Resume" } else { "Start" };
    let summary = row(area, area.height.saturating_sub(3));
    if snapshot.resumable && !resume {
        let warning = "Replace unfinished job and clear checkpoint?";
        line(frame, summary, warning, CORAL);
    } else {
        // Resume status names the checkpoint author, not the next-job preference.
        line(frame, summary, clean(&snapshot.status), MUTED);
    }
    let command = format!("{verb} {mode}");
    let controls = row(area, area.height.saturating_sub(2));
    let (text, color, keys) = commands(state, snapshot, &command);
    line(frame, controls, text, color);
    hint(frame, area, state, &keys);
}

fn commands(state: &State, snapshot: &Snapshot, command: &str) -> (&'static str, Color, String) {
    if state.page == Page::Confirm {
        let warning = if state.request.dry_run {
            "Simulation only. No public writes."
        } else {
            "Live publishes pixels. Writes cannot be undone."
        };
        return (warning, CORAL, format!("Enter / Esc No     y {command}"));
    }
    let keys = if recovery(snapshot) {
        "b Compare  e Settings"
    } else {
        "←→ Place  b Compare  e Settings  n Name"
    };
    (keys, SKY, format!("s {command}    Esc Cancel"))
}

// Two vertically adjacent RGB samples per character cell. Fit without stretching.
fn fit(area: Rect, board: &Board) -> (u16, u16) {
    let max_width = u64::from(area.width);
    let max_height = u64::from(area.height).saturating_mul(2);
    let cols = u64::from(board.width);
    let rows = u64::from(board.height);
    let width = max_width
        .min(max_height.saturating_mul(cols).div_euclid(rows))
        .max(1);
    let height = max_height
        .min(max_width.saturating_mul(rows).div_euclid(cols))
        .max(1);
    (
        u16::try_from(width).unwrap_or_default(),
        u16::try_from(height).unwrap_or_default(),
    )
}

fn sample(board: &Board, size: (u16, u16), column: u16, vertical: u16) -> Color {
    let cols = u64::from(board.width);
    let rows = u64::from(board.height);
    let source_x = u64::from(column)
        .saturating_mul(cols)
        .div_euclid(u64::from(size.0));
    let source_y = u64::from(vertical)
        .saturating_mul(rows)
        .div_euclid(u64::from(size.1));
    let offset = source_y.saturating_mul(cols).saturating_add(source_x);
    usize::try_from(offset)
        .ok()
        .and_then(|index| board.rgb.get(index))
        .map_or(INK, |&[red, green, blue]| Color::Rgb(red, green, blue))
}

fn thumbnail(frame: &mut Frame, area: Rect, title: &str, board: &Board) {
    frame.render_widget(Line::from(title).centered().fg(SKY), row(area, 0));
    if board.width == 0 || board.height == 0 || area.height <= 1 {
        return;
    }
    let body = middle(area, 1, 0);
    let size = fit(body, board);
    let image = centered(body, (size.0, size.1.div_ceil(2)));
    pixels(frame, image, size, board);
}

fn pixels(frame: &mut Frame, image: Rect, size: (u16, u16), board: &Board) {
    let buffer = frame.buffer_mut();
    for vertical in 0..image.height {
        let upper = vertical.saturating_mul(2);
        for column in 0..image.width {
            let pos = (
                image.x.saturating_add(column),
                image.y.saturating_add(vertical),
            );
            let Some(cell) = buffer.cell_mut(pos) else {
                continue;
            };
            let top = sample(board, size, column, upper);
            let bottom = sample(board, size, column, upper.saturating_add(1));
            let _ = cell.set_char('▀').set_fg(top).set_bg(bottom);
        }
    }
}
