use catppuccin::Color;
use model::{Candidate, Order, Preview, Request, Snapshot};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Style, Stylize as _},
    widgets::{Clear, List, ListItem, ListState, Paragraph, Wrap},
};
use tui_input::Input;

use super::{
    CORAL, FIELD, GOLD, INK, IRIS, MINT, MUTED, SKY, TEXT, clean, clock, line, middle, panel,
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
    let block = panel(title, color, color).bg(INK).fg(TEXT);
    let area = block.inner(bounds);
    frame.render_widget(block, bounds);
    area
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
    let target = format!("Target  {}", clean(&snapshot.saved_destination));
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
    let area = checkpoint(frame, snapshot, "Finish and clear checkpoint?");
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
        .bg(FIELD)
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
    let rows = picker.entries.iter().map(file_row);
    selectable(frame, area, rows, picker.selected);
}

fn selectable(
    frame: &mut Frame,
    area: Rect,
    choices: impl Iterator<Item = ListItem<'static>>,
    selected: usize,
) {
    let height = usize::from(area.height);
    let skip = selected.saturating_add(1).saturating_sub(height);
    let rows = choices.skip(skip).take(height);
    let index = selected.saturating_sub(skip);
    let mut selection = ListState::default().with_selected(Some(index));
    let highlight = Style::new().bg(MINT.into()).fg(INK.into()).bold();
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
    let safety = "Reviewing placements never publishes pixels.";
    line(frame, row(area, 9), safety, MUTED);
    if snapshot.resumable {
        let warning = "Starting a new job replaces the checkpoint.";
        line(frame, row(area, 10), warning, CORAL);
    }
    hint(frame, area, state, "Enter Review placements    Esc Back");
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
        "Live · review first"
    }
}

fn placement(frame: &mut Frame, snapshot: &Snapshot, state: &State, preview: &Preview) {
    let (mode, color) = if preview.request.dry_run {
        ("Dry Run", SKY)
    } else {
        ("Live", CORAL)
    };
    let count = preview.candidates.len();
    let title = preview_title(state, mode, count);
    let rows = u16::try_from(count).unwrap_or(u16::MAX).clamp(1, 8);
    let area = popup(frame, &title, (76, rows.saturating_add(11)), color);
    let Some(candidate) = preview.candidates.get(state.candidate) else {
        let warning = "No placements. Set X,Y manually.";
        line(frame, row(area, 0), warning, GOLD);
        hint(frame, area, state, "e Settings   Esc Cancel");
        return;
    };
    target(frame, area, snapshot, (preview, candidate));
    estimate(frame, area, candidate, snapshot.estimated_ps);
    placements(frame, area, preview, state.candidate);
    decision(frame, area, state, (snapshot, mode));
}

fn preview_title(state: &State, mode: &str, count: usize) -> String {
    let action = if state.page == Page::Confirm {
        "Confirm"
    } else {
        "Placements"
    };
    let number = state.candidate.saturating_add(1).min(count);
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

fn placements(frame: &mut Frame, area: Rect, preview: &Preview, selected: usize) {
    let file = preview
        .request
        .path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    line(frame, row(area, 5), clean(&file), SKY);
    let rows = preview.candidates.iter().map(|choice| {
        let position = format!("{},{}", choice.x, choice.y);
        ListItem::new(format!("{position:<12} Cost ≈ {:.1} base px", choice.cost))
    });
    selectable(frame, middle(area, 6, 3), rows, selected);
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
        "e Settings"
    } else {
        "↑↓ Select  e Settings  n Name"
    };
    (keys, SKY, format!("s {command}    Esc Cancel"))
}
