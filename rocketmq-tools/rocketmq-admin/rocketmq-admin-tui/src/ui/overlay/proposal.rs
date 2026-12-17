// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A separate window over the existing draft. Only the document scrolls, so
//! neither a long agent reason nor a long diff can displace the local controls.

#[cfg(test)]
mod tests;

use ratatui::layout::{Position, Rect};
use ratatui::text::{Line, Span};
use ratatui::Frame;
use rocketmq_tui_protocol::display_name;

use super::{effects, modal, open, paint_confirm_input, push_wrapped, theme, widgets, ViewCache};
use crate::agent::draft::Field;
use crate::agent::proposal_panel::{Entry, ProposalPanel, Scroll, Step};

pub(in crate::ui) fn paint_proposal(frame: &mut Frame, area: Rect, panel: &ProposalPanel, view: &mut ViewCache) {
    view.agent_review_drawn = false;
    view.drawn_approval = None;
    view.drawn_proposal = None;
    let rect = modal(area, 108, area.height, 1.0);
    let danger = panel.params.dangerous();
    let color = if danger { theme::DANGER } else { theme::WARNING };
    let command = panel.params.command();
    // Keep the complete command in view even when its name alone fills the border.
    let mut title = format!(" Agent proposal · {command} ");
    if title.len() > usize::from(rect.width.saturating_sub(2)) {
        title = format!(" {command} ");
    }
    let mut footer = keys(&[("PgUp/Dn", "scroll"), ("F8", "disconnect")]);
    if danger {
        footer.push_span(Span::styled(" DANGER ", theme::bold(color)));
    }
    let body = open(
        frame,
        rect,
        color,
        Line::styled(title, theme::bold(color)),
        footer,
        view,
    );
    let width = usize::from(body.width);
    let (controls, input) = controls(panel);
    let visible = usize::from(body.height).saturating_sub(controls.len());
    if visible == 0 || width < 40 {
        return;
    }
    let (lines, anchor) = document(panel, width);
    let top = anchor.min(lines.len().saturating_sub(visible));
    let buffer = frame.buffer_mut();
    for (index, line) in lines.iter().skip(top).take(visible).enumerate() {
        widgets::put_line(buffer, body.x, body.y + index as u16, line, body.width);
    }
    widgets::scrollbar(
        buffer,
        rect.right() - 1,
        body.y,
        visible as u16,
        lines.len(),
        visible,
        top,
        color,
    );
    for (index, line) in controls.iter().enumerate() {
        widgets::put_line(buffer, body.x, body.y + (visible + index) as u16, line, body.width);
    }
    if let Some(input) = input {
        let field = Rect::new(body.x, body.bottom() - 2, body.width, 1);
        effects::fill(buffer, field, theme::SURFACE_RAISED);
        let cursor = if matches!(panel.step, Step::Editing(_)) {
            let masked = panel
                .params
                .fields()
                .get(panel.selected)
                .is_none_or(|field| field.masked);
            let (text, offset) = editor_window(input, width - 2, masked);
            widgets::put(buffer, field.x + 1, field.y, &text, theme::bright(), field.width - 2);
            Position::new(field.x + 1 + offset as u16, field.y)
        } else {
            paint_confirm_input(
                buffer,
                field,
                &display_name(&input.text),
                &panel.params.confirmation(&panel.context),
                input.cursor,
            )
        };
        frame.set_cursor_position(cursor);
    }
    view.drawn_proposal = Some(panel.drawn(top, visible, lines.len()));
}

fn editor_window(input: &Entry, width: usize, masked: bool) -> (String, usize) {
    if masked {
        // Never write even an intermediate clear-text frame. Avoid allocating
        // a second body-sized string for a long locally pasted message.
        let offset = input.cursor.min(width.saturating_sub(1));
        let start = input.cursor - offset;
        let count = input.text.chars().count().saturating_sub(start).min(width);
        return (theme::GLYPH_MASK.repeat(count), offset);
    }
    let text = display_name(&input.text.replace('\n', ";"));
    let (visible, offset) = widgets::field_window(&text, input.cursor, width);
    (visible.to_owned(), offset)
}

fn document(panel: &ProposalPanel, width: usize) -> (Vec<Line<'static>>, usize) {
    let mut lines = Vec::new();
    if let Some(error) = &panel.error {
        push_wrapped(
            &mut lines,
            width,
            Span::raw(""),
            &display_name(error),
            theme::bold(theme::DANGER),
        );
    }
    lines.push(Line::styled(
        format!("Agent proposal · e_{}", panel.id),
        theme::accent(),
    ));
    for (label, text) in [
        ("Session", &panel.alias),
        ("Context", &panel.context),
        ("Agent reason", &panel.reason),
    ] {
        push_wrapped(
            &mut lines,
            width,
            Span::styled(format!("{label:<14}"), theme::muted()),
            &display_name(text),
            theme::bright(),
        );
    }
    let fields = panel.params.fields();
    lines.push(Line::styled(format!("Parameters · {}", fields.len()), theme::accent()));
    let mut selected = 0;
    for (index, field) in fields.iter().enumerate() {
        let focused = index == panel.selected;
        if focused {
            selected = lines.len();
            if matches!(panel.step, Step::Editing(_)) {
                push_wrapped(&mut lines, width, Span::raw(""), &field.hint, theme::accent());
                if field.name == "entries" {
                    lines.push(Line::styled("Ctrl+J adds another key=value pair", theme::muted()));
                }
            }
        }
        parameter(&mut lines, width, field, focused);
    }
    let changes = lines.len();
    let mut confirmation = changes;
    if let Step::Ready { rows, .. } = &panel.step {
        lines.push(Line::styled("Preflight", theme::accent()));
        if fields.iter().any(|field| field.defaulted) {
            lines.push(Line::styled(
                "Defaults may overwrite current values",
                theme::bold(theme::WARNING),
            ));
        }
        for row in rows {
            push_wrapped(&mut lines, width, Span::raw("  "), &display_name(row), theme::text());
        }
        confirmation = lines.len();
        push_wrapped(
            &mut lines,
            width,
            Span::styled("Confirm  ", theme::muted()),
            &display_name(&panel.params.confirmation(&panel.context)),
            theme::bold(theme::WARNING),
        );
    }
    let anchor = match panel.scroll {
        Scroll::Row(offset) => offset,
        Scroll::Selected => selected,
        Scroll::Changes => changes,
        Scroll::Confirmation => confirmation,
    };
    (lines, anchor)
}

fn parameter(lines: &mut Vec<Line<'static>>, width: usize, field: &Field, focused: bool) {
    let (pointer, style) = if focused {
        (theme::GLYPH_POINTER, theme::bold(theme::CYAN))
    } else {
        (" ", theme::muted())
    };
    let mut label = Span::styled(format!("{pointer} {:<19}", field.name), style);
    if label.width() + 16 > width {
        lines.push(Line::from(label));
        label = Span::raw("    ");
    }
    let mut source = String::new();
    if field.local {
        source.push_str("[local] ");
    }
    if field.defaulted {
        source.push_str("[default] ");
    }
    let value = if field.value.is_empty() {
        if field.required {
            "(required)"
        } else {
            "(omitted)"
        }
    } else if field.masked {
        "(hidden)"
    } else if let Some(delimiter) = list_delimiter(field.name) {
        let items = field
            .value
            .split([delimiter, '\n'])
            .map(str::trim)
            .filter(|item| !item.is_empty());
        let count = items.clone().count();
        let unit = if count == 1 { "item" } else { "items" };
        push_wrapped(lines, width, label, &format!("{source}{count} {unit}"), theme::bright());
        for (index, item) in items.enumerate() {
            let ordinal = Span::styled(format!("    {:>2}. ", index + 1), theme::muted());
            push_wrapped(lines, width, ordinal, &display_name(item), theme::bright());
        }
        return;
    } else {
        &field.value
    };
    source.push_str(&display_name(value));
    push_wrapped(lines, width, label, &source, theme::bright());
}

fn list_delimiter(name: &str) -> Option<char> {
    match name {
        "group_names" | "broker_names" | "cluster_names" | "usernames" | "subjects" | "resources" | "actions"
        | "source_ip" => Some(','),
        "entries" | "broker_controller_ids" | "controller_address" | "config_types" | "order_conf" => Some(';'),
        _ => None,
    }
}

fn keys(actions: &[(&str, &str)]) -> Line<'static> {
    let mut line = Line::default();
    for (key, action) in actions {
        line.push_span(widgets::keycap(key));
        line.push_span(Span::styled(format!(" {action} "), theme::muted()));
    }
    line
}

fn controls(panel: &ProposalPanel) -> (Vec<Line<'static>>, Option<&Entry>) {
    let status = |hint: String| match &panel.error {
        Some(error) => Line::styled(display_name(error), theme::bold(theme::DANGER)),
        None => Line::styled(hint, theme::bold(theme::WARNING)),
    };
    let mut controls = Vec::new();
    let mut input = None;
    match &panel.step {
        Step::Editing(entry) => {
            input = Some(entry);
            if let Some(field) = panel.params.fields().get(panel.selected) {
                controls.push(status(format!("Edit {}", field.name)));
            }
            controls.push(Line::default());
            controls.push(keys(&[("Enter", "save"), ("Ctrl+U", "clear"), ("Esc", "back")]));
        }
        Step::Ready {
            confirmation: Some(entry),
            ..
        } => {
            input = Some(entry);
            controls.push(status(if panel.params.command() == "topic.update" {
                "Type the topic name to execute".to_owned()
            } else {
                "Type the exact name to execute".to_owned()
            }));
            controls.push(Line::default());
            controls.push(keys(&[("Enter", "execute"), ("Esc", "back")]));
        }
        Step::Submitted => controls.push(status("Submitting…".to_owned())),
        Step::Checking | Step::Draft | Step::Ready { confirmation: None, .. } => {
            if matches!(panel.step, Step::Checking) {
                controls.push(status("Reading current values…".to_owned()));
            } else {
                let fields = panel.params.fields();
                let (hint, action) = if matches!(panel.step, Step::Ready { .. }) {
                    ("Review all changes before confirming", ("F7", "confirm"))
                } else if panel.params.command() == "topic.update" {
                    ("Omitted fields keep existing values", ("F5", "preflight"))
                } else if fields.iter().any(|field| field.defaulted) {
                    ("Defaults may overwrite current values", ("F5", "preflight"))
                } else {
                    ("Review before preflight", ("F5", "preflight"))
                };
                controls.push(status(hint.to_owned()));
                controls.push(if fields.is_empty() {
                    keys(&[action])
                } else {
                    keys(&[("Tab", "field"), ("Enter", "edit"), action])
                });
            }
            controls.push(keys(&[("F6", "next"), ("F9", "reject"), ("Esc", "close")]));
        }
    }
    (controls, input)
}
