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

//! The prompt occupies the workspace so a keystroke cannot operate
//! the underlying command. Reserve the connection strip for agent stop.
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::widgets::{Block, Paragraph};
use ratatui::Frame;

use super::theme;
use crate::inspection::Picker;
use crate::text::{display_width, escape_line, slice_columns, truncate};

pub(super) fn paint(frame: &mut Frame, area: Rect, picker: &mut Picker) {
    let heading = format!(" Select message  {}/{} ", picker.cursor + 1, picker.rows.len());
    let border = Block::bordered()
        .title(heading)
        .border_style(Style::new().fg(theme::CYAN));
    let inner = border.inner(area);
    frame.render_widget(border, area);
    let visible = usize::from(inner.height.saturating_sub(3)) / 2;
    if visible == 0 {
        return;
    }
    let first = picker
        .cursor
        .saturating_sub(visible / 2)
        .min(picker.rows.len().saturating_sub(visible));
    let mut lines = vec![
        Line::styled(
            " Choose a match for read-only inspection",
            Style::new().fg(theme::MUTED),
        ),
        Line::default(),
    ];
    for (i, row) in picker.rows.iter().enumerate().skip(first).take(visible) {
        let (mark, style) = if i == picker.cursor {
            picker.drawn = true;
            (">", Style::new().fg(theme::BRIGHT).bg(theme::SELECTION))
        } else {
            (" ", theme::text())
        };
        lines.push(Line::styled(
            format!(
                " {mark} {}   Q{}   offset {}",
                escape_line(&row.label),
                row.queue,
                escape_line(&row.offset)
            ),
            style,
        ));
        let detail = format!("{}   {}", escape_line(&row.stored_at), escape_line(&row.broker));
        let width = usize::from(inner.width).saturating_sub(3);
        if i == picker.cursor && display_width(&detail) > width {
            picker.column = picker.column.min(display_width(&detail) - width);
            lines[1] = Line::styled(" Left/Right scroll broker name", Style::new().fg(theme::MUTED));
            let prefix = if picker.column == 0 { "   " } else { "  …" };
            let part = slice_columns(&detail, picker.column, width + 1);
            lines.push(Line::styled(format!("{prefix}{}", truncate(part, width)), style));
        } else {
            lines.push(Line::styled(format!("   {}", truncate(&detail, width)), style));
        }
    }
    lines.push(Line::styled(
        " Up/Down move   Enter select   Esc cancel",
        Style::new().fg(theme::CYAN),
    ));
    frame.render_widget(Paragraph::new(lines), inner);
}
