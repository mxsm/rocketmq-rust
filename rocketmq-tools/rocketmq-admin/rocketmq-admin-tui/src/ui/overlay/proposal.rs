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
use crate::agent::proposal_panel::{Entry, Field, ProposalPanel, Scroll, Step, FIELDS};

pub(in crate::ui) fn paint_proposal(frame: &mut Frame, area: Rect, panel: &ProposalPanel, view: &mut ViewCache) {
    view.agent_review_drawn = false;
    view.drawn_approval = None;
    view.drawn_proposal = None;
    let rect = modal(area, 108, area.height, 1.0);
    let body = open(
        frame,
        rect,
        theme::WARNING,
        Line::styled(" Agent proposal · topic.update ", theme::bold(theme::WARNING)),
        keys(&[("PgUp/Dn", "scroll"), ("F8", "disconnect")]),
        view,
    );
    let width = usize::from(body.width);
    let (controls, input) = controls(panel, width);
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
        theme::WARNING,
    );
    for (index, line) in controls.iter().enumerate() {
        widgets::put_line(buffer, body.x, body.y + (visible + index) as u16, line, body.width);
    }
    if let Some(input) = input {
        let field = Rect::new(body.x, body.bottom() - 2, body.width, 1);
        effects::fill(buffer, field, theme::SURFACE_RAISED);
        let cursor = if matches!(panel.step, Step::Editing(_)) {
            let (text, offset) = widgets::field_window(&input.text, input.cursor, width - 2);
            widgets::put(buffer, field.x + 1, field.y, text, theme::bright(), field.width - 2);
            Position::new(field.x + 1 + offset as u16, field.y)
        } else {
            paint_confirm_input(
                buffer,
                field,
                &input.text,
                panel.params.topic.as_deref().unwrap_or_default(),
                input.cursor,
            )
        };
        frame.set_cursor_position(cursor);
    }
    view.drawn_proposal = Some(panel.drawn(top, visible, lines.len()));
}

fn document(panel: &ProposalPanel, width: usize) -> (Vec<Line<'static>>, usize) {
    let mut lines = Vec::new();
    if let Some(error) = &panel.error {
        push_wrapped(&mut lines, width, Span::raw(""), error, theme::bold(theme::DANGER));
    }
    lines.push(Line::styled(format!("Execution e_{}", panel.id), theme::accent()));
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
    lines.push(Line::styled("Parameters", theme::accent()));
    let mut selected = 0;
    for field in FIELDS {
        let focused = field == panel.selected();
        if focused {
            selected = lines.len();
        }
        let value = field.value(&panel.params);
        let placeholder = if matches!(field, Field::Topic | Field::TargetType | Field::Target) {
            "(required)"
        } else {
            "(omitted)"
        };
        let marker = if focused { theme::GLYPH_POINTER } else { " " };
        push_wrapped(
            &mut lines,
            width,
            Span::styled(
                format!("{marker} {:<18}", field.name()),
                if focused {
                    theme::bold(theme::CYAN)
                } else {
                    theme::muted()
                },
            ),
            value.as_deref().unwrap_or(placeholder),
            if value.is_some() {
                theme::bright()
            } else {
                theme::faint()
            },
        );
    }
    let changes = lines.len();
    if let Step::Ready { rows, .. } = &panel.step {
        lines.push(Line::styled("Preflight · current → proposed", theme::accent()));
        for row in rows {
            push_wrapped(&mut lines, width, Span::raw("  "), &display_name(row), theme::text());
        }
    }
    let anchor = match panel.scroll {
        Scroll::Row(offset) => offset,
        Scroll::Selected => selected,
        Scroll::Changes => changes,
    };
    (lines, anchor)
}

fn keys(actions: &[(&str, &str)]) -> Line<'static> {
    let mut line = Line::default();
    for (key, action) in actions {
        line.push_span(widgets::keycap(key));
        line.push_span(Span::styled(format!(" {action} "), theme::muted()));
    }
    line
}

fn controls(panel: &ProposalPanel, width: usize) -> (Vec<Line<'static>>, Option<&Entry>) {
    let status = |hint: String| match &panel.error {
        Some(error) => Line::styled(display_name(error), theme::bold(theme::DANGER)),
        None => Line::styled(hint, theme::bold(theme::WARNING)),
    };
    let mut controls = Vec::new();
    let mut input = None;
    match &panel.step {
        Step::Editing(entry) => {
            input = Some(entry);
            controls.push(status(format!("Edit {}", panel.selected().name())));
            push_wrapped(
                &mut controls,
                width,
                Span::raw(""),
                panel.selected().hint(),
                theme::text(),
            );
            controls.push(Line::default());
            controls.push(keys(&[("Enter", "save"), ("Ctrl+U", "clear"), ("Esc", "back")]));
        }
        Step::Ready {
            confirmation: Some(entry),
            ..
        } => {
            input = Some(entry);
            controls.push(status("Type the topic name to execute".to_owned()));
            controls.push(Line::default());
            controls.push(keys(&[("Enter", "execute"), ("Esc", "back")]));
        }
        Step::Submitted => controls.push(status("Submitting…".to_owned())),
        Step::Checking | Step::Draft | Step::Ready { confirmation: None, .. } => {
            if matches!(panel.step, Step::Checking) {
                controls.push(status("Reading current values…".to_owned()));
            } else {
                let (hint, action) = if matches!(panel.step, Step::Ready { .. }) {
                    ("Review all changes before confirming", ("F7", "confirm"))
                } else {
                    ("Omitted fields keep existing values", ("F5", "preflight"))
                };
                controls.push(status(hint.to_owned()));
                controls.push(keys(&[("Tab", "field"), ("Enter", "edit"), action]));
            }
            controls.push(keys(&[("F6", "next"), ("F9", "reject"), ("Esc", "close")]));
        }
    }
    (controls, input)
}
