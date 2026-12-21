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

//! Result pane: tables, documents, the running view, and the getting-started guide.

#[cfg(feature = "agent-control")]
mod agent;
mod broker_map;
mod queue_lag;
pub(super) mod trends;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::Frame;

use super::effects;
use super::theme;
use super::widgets;
use super::Ctx;
use super::HitTarget;
use super::ViewCache;
use crate::result_view::lacks_target_check;
use crate::result_view::Chart;
use crate::result_view::ChartData;
use crate::result_view::Grid;
use crate::result_view::LineKind;
use crate::result_view::ResultBody;
use crate::result_view::ResultTone;
use crate::result_view::ResultView;
use crate::result_view::COLUMN_GAP;
use crate::state::AppState;
use crate::state::CommandExecutionState;
use crate::state::ExecutionPhase;
use crate::state::FocusArea;
use crate::state::Pane;
use crate::text::display_width;
use crate::text::slice_columns;
use crate::text::truncate;
use crate::view_model::TopicUpdateStatus;

/// Ticks the border keeps the outcome color after a command finished.
const FLASH_TICKS: u64 = 36;
/// Ticks over which the rows of a new result cascade in.
const REVEAL_TICKS: u64 = 14;
const REVEAL_ROWS_PER_TICK: usize = 4;
/// Longest line that is still syntax highlighted on every frame.
const HIGHLIGHT_LIMIT: usize = 4096;
const BAR_MAX_WIDTH: u16 = 44;

/// Geometry shared by viewport synchronization, painting and hit registration.
#[derive(Debug, Clone, Copy)]
pub(super) struct ResultLayout {
    area: Rect,
    trends: Option<trends::Layout>,
    chart: Rect,
    pub(super) chart_available: bool,
    header: Rect,
    /// The full selectable strip includes the row pointer and trailing padding.
    rows: Rect,
    /// Text and columns use the narrower span between the two padding cells.
    pub(super) body: Rect,
    scrollbar: Rect,
}

impl ResultLayout {
    fn visible_chart(self, result: &ResultView) -> Option<&Chart> {
        result.chart().filter(|_| !self.chart.is_empty())
    }

    pub(super) fn prepare_trends(&mut self, state: &mut AppState, wide: bool) -> Option<usize> {
        let total = state.lag_history()?.series().len();
        let layout = trends::Layout::new(self.area, wide)?;
        self.chart_available = true;
        if state.trend.table_only {
            return None;
        }
        let rows = usize::from(layout.rows.height);
        let cursor = &mut state.trend;
        cursor.selected = cursor.selected.min(total - 1);
        cursor.top = widgets::scroll_into_view(cursor.top, cursor.selected, total, rows, 0);
        self.trends = Some(layout);
        Some(rows)
    }

    pub(super) fn for_result(area: Rect, result: Option<&ResultView>, wide: bool) -> Self {
        let inner = widgets::inset(area);
        let chart = result
            .and_then(ResultView::chart)
            .filter(|_| wide && inner.width >= 72 && inner.height >= 14);
        // At the minimum height the chart uses nine rows, leaving the header and four data rows.
        let height = match chart.filter(|chart| !chart.table_only).map(|chart| &chart.data) {
            Some(ChartData::Queues(_)) => (inner.height / 2).clamp(9, 14),
            Some(ChartData::Brokers(_)) => broker_map::height(inner.width, inner.height - 5),
            None => 0,
        };
        Self::split(
            area,
            result.and_then(ResultView::grid).is_some(),
            height,
            chart.is_some(),
        )
    }

    fn split(area: Rect, grid: bool, chart_height: u16, chart_available: bool) -> Self {
        let inner = widgets::inset(area);
        let chart = Rect {
            height: chart_height,
            ..inner
        };
        let header = Rect {
            y: chart.bottom(),
            height: u16::from(grid).min(inner.height - chart.height),
            ..inner
        };
        let rows = Rect {
            y: header.bottom(),
            height: inner.bottom().saturating_sub(header.bottom()),
            ..inner
        };
        let body = Rect {
            x: rows.x.saturating_add(1),
            width: rows.width.saturating_sub(2),
            ..rows
        };
        let scrollbar = Rect {
            x: area.right().saturating_sub(1),
            width: area.width.min(1),
            ..rows
        };
        Self {
            area,
            trends: None,
            chart,
            chart_available,
            header,
            rows,
            body,
            scrollbar,
        }
    }
}

pub(super) fn paint(frame: &mut Frame, ctx: &Ctx<'_>, layout: ResultLayout, view: &mut ViewCache) {
    let state = ctx.state;
    let motion = state.motion();
    let focused = state.focus == FocusArea::Result;
    let running = state.execution.phase() == ExecutionPhase::Running;
    let result = state.displayed_result();

    let mut border = ctx.pane_border(Pane::Result);
    if running {
        border = theme::mix(border, theme::CYAN, 0.55);
    }
    let outcome = [
        (ExecutionPhase::Succeeded, theme::SUCCESS),
        (ExecutionPhase::Failed, theme::DANGER),
        (ExecutionPhase::Cancelled, theme::WARNING),
    ]
    .into_iter()
    .find_map(|(phase, color)| ctx.phase_age(phase).map(|age| (color, ctx.tick - age)));
    if let Some((color, since)) = outcome {
        if motion.is_playing(since, FLASH_TICKS) {
            border = theme::mix(color, border, motion.transition(since, FLASH_TICKS));
        }
    }

    if let (Some(layout), Some(history)) = (layout.trends, state.monitoring.as_ref()) {
        trends::paint(frame, ctx, layout, history, view);
        #[cfg(feature = "agent-control")]
        if state.overlay() == crate::state::Overlay::None {
            view.drawn_query = state.agent_snapshot().map(|snapshot| crate::agent::admission::Drawn {
                snapshot: snapshot.clone(),
                view: rocketmq_tui_protocol::View::LagHistory,
            });
        }
        return;
    }
    let caption = result.map_or("Result", ResultView::title);
    #[cfg(feature = "agent-control")]
    let agent = state
        .agent_result_details()
        .map(|(command, cluster)| (format!("Agent · {command}"), cluster));
    #[cfg(feature = "agent-control")]
    let caption = agent.as_ref().map_or(caption, |(owner, _)| owner.as_str());
    let mut title = vec![widgets::pane_title(caption, focused)];
    if state.result_zoom {
        title.push(Span::styled("zoomed ", theme::faint()));
    }
    let mut title = Line::from(title);
    let available = usize::from(layout.area.width).saturating_sub(title.width() + 8);
    let status = status(ctx, available);
    #[cfg(feature = "agent-control")]
    if let Some((_, cluster)) = agent {
        // A clipped cluster name could identify a different target.
        let target = Span::styled(format!("· {} ", cluster.escape_debug()), theme::muted());
        let reserved = title.width() + status.as_ref().map_or(0, Line::width) + 4;
        if reserved + target.width() <= usize::from(layout.area.width) {
            title.spans.insert(1, target);
        }
    }
    if let Some(status) = status.as_ref().filter(|_| state.monitoring.is_some()) {
        let room = usize::from(layout.area.width).saturating_sub(status.width() + 4);
        if title.width() > room {
            title = Line::styled(truncate(" Monitoring ", room).into_owned(), theme::accent());
        }
    }
    let mut block = widgets::pane(border).title_top(title);
    if let Some(status) = status {
        block = block.title_top(status.right_aligned());
    }
    let warning = target_warning(state);
    #[cfg(feature = "agent-control")]
    let warning = warning.or_else(|| agent::footer(layout, result?.agent_snapshot.as_ref()?));
    let unknown = result.is_some_and(|view| view.topic_update == Some(TopicUpdateStatus::Unknown));
    let reserved = warning.is_some() || unknown;
    let mut footer = warning.unwrap_or_default();
    if unknown {
        // Keep the recovery instruction visible after toasts expire and when
        // the row with the unconfirmed write has scrolled out of view.
        let available = usize::from(layout.area.width).saturating_sub(footer.width() + 2);
        let advice = " Check current state first. Do not retry. ";
        let compact = if available >= advice.len() {
            advice
        } else {
            " Check first. No retry. "
        };
        footer.push_span(Span::styled(compact, theme::bold(theme::WARNING)));
    }
    if let Some(result) = result {
        if matches!(result.body(), ResultBody::Lines(_)) {
            let wrap = if result.wraps() { " wrap on " } else { " wrap off " };
            footer.push_span(Span::styled(wrap, theme::faint()));
        }
        // Keep the warning legible even when the grid position spans most of a narrow pane.
        if let Some(position) = position(result, layout)
            .filter(|position| !reserved || footer.width() + position.width() + 2 <= usize::from(layout.area.width))
        {
            block = block.title_bottom(position.right_aligned());
        }
    }
    if !footer.spans.is_empty() {
        block = block.title_bottom(footer);
    }
    frame.render_widget(block, layout.area);
    view.register(layout.area, HitTarget::Result);
    if layout.chart.is_empty() && layout.header.is_empty() && layout.rows.is_empty() {
        return;
    }

    let buffer = frame.buffer_mut();
    match result {
        None if running => paint_running(buffer, ctx, layout.rows),
        None => paint_guide(buffer, ctx, layout.rows),
        Some(result) => {
            match result.body() {
                ResultBody::Grid(grid) => {
                    paint_grid(buffer, ctx, layout, result, grid, view);
                    #[cfg(feature = "agent-control")]
                    if !layout.body.is_empty() && state.overlay() == crate::state::Overlay::None {
                        view.drawn_query = agent::drawn(layout, result);
                    }
                }
                ResultBody::Lines(_) => paint_lines(buffer, ctx, layout.body, result),
            }
            let track = layout.scrollbar;
            widgets::scrollbar(
                buffer,
                track.x,
                track.y,
                track.height,
                result.row_count(),
                view.result_rows,
                result.top(),
                if focused { theme::CYAN } else { theme::FAINT },
            );
        }
    }
}

/// Use the request that produced the pane, even if the operator has moved the selection.
fn target_warning(state: &AppState) -> Option<Line<'static>> {
    state.context_name.as_ref()?;
    // Manual consumer and topic commands can still use unscoped APIs.
    #[cfg(feature = "agent-control")]
    if matches!(
        state.agent_result_details(),
        Some((
            "consumer.progress" | crate::monitoring::COMMAND | "topic.route" | "topic.cluster",
            _
        ))
    ) {
        return None;
    }
    let unverified = match &state.execution {
        CommandExecutionState::Running {
            execution_id,
            command_id,
        } => state.reviewed_execution != Some(*execution_id) && lacks_target_check(command_id),
        _ => state.result().is_some_and(|result| result.unverified_target),
    };
    unverified.then(|| Line::styled(" Target unverified ", theme::bold(theme::WARNING)))
}

/// Builds the outcome marker shown in the top border.
fn status(ctx: &Ctx<'_>, available: usize) -> Option<Line<'static>> {
    let state = ctx.state;
    let duration = state.run_duration().map(widgets::format_duration);
    let (glyph, text, color) = match state.execution.phase() {
        ExecutionPhase::Idle | ExecutionPhase::Confirming => return None,
        ExecutionPhase::Running => (
            ctx.running_marker(),
            format!("running {}", duration.unwrap_or_default()),
            theme::CYAN,
        ),
        ExecutionPhase::Succeeded => (
            theme::GLYPH_OK,
            duration.unwrap_or_else(|| "done".to_string()),
            theme::SUCCESS,
        ),
        // The table title already identifies the exact batch status.
        ExecutionPhase::Failed if state.displayed_result().is_some_and(|view| view.topic_update.is_some()) => {
            return None
        }
        ExecutionPhase::Failed => (theme::GLYPH_FAIL, "failed".to_string(), theme::DANGER),
        ExecutionPhase::Cancelled => (theme::GLYPH_STOP, "cancelled".to_string(), theme::WARNING),
    };
    let text = if let Some(history) = state.monitoring.as_ref().filter(|_| {
        matches!(
            state.execution.phase(),
            ExecutionPhase::Running | ExecutionPhase::Succeeded
        )
    }) {
        let summary = history.status();
        if display_width(&summary) + display_width(&text) + 3 <= available {
            format!("{summary} · {text}")
        } else if display_width(&summary) <= available {
            summary
        } else {
            history.compact_status()
        }
    } else {
        text
    };
    Some(Line::from(Span::styled(
        format!(" {glyph} {} ", text.trim_end()),
        theme::bold(color),
    )))
}

/// Builds the viewport position shown in the bottom border.
fn position(result: &ResultView, layout: ResultLayout) -> Option<Line<'static>> {
    let body = layout.body;
    let total = result.row_count();
    if total == 0 || body.is_empty() {
        return None;
    }
    let text = match result.body() {
        ResultBody::Grid(grid) => {
            if let Some(ChartData::Brokers(map)) = layout.visible_chart(result).map(|chart| &chart.data) {
                let columns = if map.first_column == 0 {
                    String::new()
                } else {
                    format!(" · ◂ cols {}-6/6", map.first_column + 1)
                };
                return Some(Line::styled(
                    format!(" row {}/{total}{columns} ", result.cursor() + 1),
                    theme::faint(),
                ));
            }
            let window = grid.column_window(result.column(), body.width);
            let (Some((first, _)), Some((last, _))) = (window.columns.first(), window.columns.last()) else {
                return None;
            };
            format!(
                " row {}/{total} · {}cols {}-{}/{}{} ",
                result.cursor() + 1,
                if window.hidden_left { "◂ " } else { "" },
                first + 1,
                last + 1,
                grid.headers().len(),
                if window.hidden_right { " ▸" } else { "" },
            )
        }
        ResultBody::Lines(_) => {
            let last = (result.top() + usize::from(body.height)).min(total);
            format!(" {}-{last}/{total} ", result.top() + 1)
        }
    };
    Some(Line::from(Span::styled(text, theme::faint())))
}

/// Returns how many rows of a just-arrived result are shown yet.
fn revealed_rows(ctx: &Ctx<'_>) -> usize {
    let motion = ctx.state.motion();
    [ExecutionPhase::Succeeded, ExecutionPhase::Failed]
        .into_iter()
        .find_map(|phase| ctx.phase_age(phase))
        .filter(|age| motion.is_playing(ctx.tick - age, REVEAL_TICKS))
        .map_or(usize::MAX, |age| (age as usize + 1) * REVEAL_ROWS_PER_TICK)
}

fn paint_grid(
    buffer: &mut Buffer,
    ctx: &Ctx<'_>,
    layout: ResultLayout,
    result: &ResultView,
    grid: &Grid,
    view: &mut ViewCache,
) {
    let body = layout.body;
    let mut brokers = None;
    if let Some(chart) = layout.visible_chart(result) {
        let execution_id = chart.execution_id;
        let cursor = result.cursor();
        match &chart.data {
            ChartData::Queues(snapshot) => {
                queue_lag::paint(buffer, ctx, layout.chart, snapshot, execution_id, cursor, view)
            }
            ChartData::Brokers(map) => {
                broker_map::paint(buffer, ctx, layout.chart, map, execution_id, cursor, view);
                brokers = Some((map, execution_id));
            }
        }
    }
    let (window, gap) = if let Some((map, _)) = brokers {
        broker_map::columns(map, body.width)
    } else {
        (grid.column_window(result.column(), body.width), COLUMN_GAP)
    };
    effects::fill(buffer, layout.header, theme::SURFACE);
    let mut x = body.x;
    for (column, width) in &window.columns {
        put_cell(
            buffer,
            x,
            layout.header.y,
            match *column {
                2 if brokers.is_some() => "ID",
                7 if brokers.is_some() => "State",
                _ => &grid.headers()[*column],
            },
            *width,
            grid.is_numeric(*column) && !(brokers.is_some() && matches!(*column, 5 | 6)),
            if brokers.is_some() {
                theme::accent()
            } else {
                theme::bright()
            },
        );
        x += width + gap;
    }
    if body.is_empty() {
        return;
    }
    if grid.row_count() == 0 {
        widgets::put(buffer, body.x, body.y, "No rows.", theme::faint(), body.width);
        return;
    }

    let focused = ctx.state.focus == FocusArea::Result;
    for offset in 0..usize::from(body.height).min(revealed_rows(ctx)) {
        let index = result.top() + offset;
        if index >= grid.row_count() {
            break;
        }
        let row = Rect {
            y: layout.rows.y + offset as u16,
            height: 1,
            ..layout.rows
        };
        view.register(row, HitTarget::ResultRow(index));

        let selected = index == result.cursor();
        let background = match (selected, focused) {
            (true, true) => theme::SELECTION,
            (true, false) => theme::SURFACE_RAISED,
            (false, _) if ctx.hovered(row) => theme::SURFACE,
            (false, _) if index % 2 == 1 => theme::STRIPE,
            (false, _) => theme::BACKGROUND,
        };
        if background != theme::BACKGROUND {
            effects::fill(buffer, row, background);
        }
        let style = if selected {
            widgets::put(buffer, row.x, row.y, theme::GLYPH_POINTER, theme::bright(), 1);
            theme::bright()
        } else {
            theme::text()
        };
        let mut x = body.x;
        for (column, width) in &window.columns {
            if let Some((map, execution_id)) = brokers.filter(|_| matches!(*column, 5 | 6)) {
                let cell = Rect::new(x, row.y, *width, 1);
                broker_map::paint_rate(buffer, cell, map, index, *column);
                view.register(
                    cell,
                    HitTarget::ChartRow {
                        execution_id,
                        row: index,
                    },
                );
            } else if brokers.is_some() && *column == 7 {
                broker_map::paint_state(buffer, Rect::new(x, row.y, *width, 1), grid.cell(index, *column));
            } else {
                put_cell(
                    buffer,
                    x,
                    row.y,
                    grid.cell(index, *column),
                    *width,
                    grid.is_numeric(*column),
                    style,
                );
            }
            x += width + gap;
        }
    }
}

fn put_cell(buffer: &mut Buffer, x: u16, y: u16, text: &str, width: u16, align_right: bool, style: Style) {
    // IDs, addresses and counters commonly fit as one printable byte per cell.
    // Preserve the grapheme-aware renderer for clipping, controls and Unicode.
    if text.len() <= usize::from(width) && text.bytes().all(|byte| matches!(byte, b' '..=b'~')) {
        let len = text.len() as u16;
        let indent = if align_right { width - len } else { 0 };
        for (cell, byte) in effects::row_mut(buffer, x + indent, y, len)
            .iter_mut()
            .zip(text.bytes())
        {
            cell.set_char(char::from(byte)).set_style(style);
        }
        return;
    }
    let shown = truncate(text, usize::from(width));
    let indent = if align_right {
        width.saturating_sub(display_width(&shown) as u16)
    } else {
        0
    };
    widgets::put(buffer, x + indent, y, &shown, style, width - indent);
}

fn paint_lines(buffer: &mut Buffer, ctx: &Ctx<'_>, body: Rect, result: &ResultView) {
    if body.is_empty() {
        return;
    }
    if result.row_count() == 0 {
        widgets::put(
            buffer,
            body.x,
            body.y,
            "The command returned no output.",
            theme::faint(),
            body.width,
        );
        return;
    }

    for offset in 0..usize::from(body.height).min(revealed_rows(ctx)) {
        let Some(row) = result.row(result.top() + offset) else {
            break;
        };
        let Some(document_line) = result.line(row.line) else {
            continue;
        };
        let Some(text) = document_line.text.get(row.start..row.end) else {
            continue;
        };
        let line = styled(document_line.kind, text, row.first, result.tone());
        let y = body.y + offset as u16;
        if result.column() == 0 {
            widgets::put_line(buffer, body.x, y, &line, body.width);
        } else {
            let panned = pan(&line, result.column(), usize::from(body.width));
            widgets::put_line(buffer, body.x, y, &panned, body.width);
        }
    }
}

fn styled(kind: LineKind, text: &str, first: bool, tone: ResultTone) -> Line<'_> {
    match kind {
        LineKind::Plain if tone == ResultTone::Failure => Line::from(Span::styled(
            text,
            theme::colored(theme::mix(theme::DANGER, theme::BRIGHT, 0.4)),
        )),
        LineKind::Plain => Line::from(Span::styled(text, theme::text())),
        LineKind::Heading => Line::from(Span::styled(text, theme::bright())),
        LineKind::Structured => structured_line(text),
        LineKind::Success => marked(text, first, theme::SUCCESS),
        LineKind::Failure => marked(text, first, theme::DANGER),
        LineKind::Summary { succeeded, failed } => Line::from(vec![
            count_chip(theme::GLYPH_OK, succeeded, "succeeded", theme::SUCCESS),
            Span::raw("  "),
            count_chip(theme::GLYPH_FAIL, failed, "failed", theme::DANGER),
        ]),
    }
}

/// Colors the leading mark of the first row of a summary entry.
fn marked(text: &str, first: bool, color: Color) -> Line<'_> {
    let mark_end = text.char_indices().nth(1).map(|(index, _)| index);
    match mark_end {
        Some(mark_end) if first => Line::from(vec![
            Span::styled(&text[..mark_end], theme::bold(color)),
            Span::styled(&text[mark_end..], theme::text()),
        ]),
        _ => Line::from(Span::styled(text, theme::text())),
    }
}

fn count_chip(glyph: &str, count: usize, noun: &str, color: Color) -> Span<'static> {
    let label = format!("{glyph} {count} {noun}");
    if count == 0 {
        Span::styled(format!(" {label} "), theme::faint())
    } else {
        widgets::chip(&label, theme::BACKGROUND, color)
    }
}

/// Splits one line of JSON or of a Rust debug representation into colored tokens.
///
/// Keys, strings, numbers, and literals each get a color, and the type names and
/// brackets that only give the value its shape recede. The scan is line-local and
/// forgiving: text in neither notation simply stays plain.
fn structured_line(text: &str) -> Line<'_> {
    if text.len() > HIGHLIGHT_LIMIT {
        return Line::from(Span::styled(text, theme::text()));
    }

    let key = theme::colored(theme::CYAN);
    let string = theme::colored(theme::mix(theme::SUCCESS, theme::BRIGHT, 0.35));
    let number = theme::colored(theme::mix(theme::WARNING, theme::BRIGHT, 0.2));
    let literal = theme::colored(theme::PRIMARY);
    let bytes = text.as_bytes();
    let mut spans = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let start = index;
        let style = match bytes[index] {
            b'"' => {
                index += 1;
                while index < bytes.len() {
                    match bytes[index] {
                        b'\\' => index += 2,
                        b'"' => {
                            index += 1;
                            break;
                        }
                        _ => index += 1,
                    }
                }
                // An escape at the very end can step past the line.
                index = index.min(bytes.len());
                while !text.is_char_boundary(index) {
                    index += 1;
                }
                if text[index..].trim_start().starts_with(':') {
                    key
                } else {
                    string
                }
            }
            b'-' | b'0'..=b'9' => {
                while index < bytes.len() && matches!(bytes[index], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9') {
                    index += 1;
                }
                number
            }
            b'{' | b'}' | b'[' | b']' | b'(' | b')' | b',' | b':' => {
                index += 1;
                theme::muted()
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                while index < bytes.len() && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_') {
                    index += 1;
                }
                let rest = text[index..].trim_start();
                if matches!(&text[start..index], "true" | "false" | "null" | "None") {
                    literal
                } else if rest.starts_with(':') && !rest.starts_with("::") {
                    key
                } else if rest.starts_with(['{', '(']) {
                    // A type or variant name that only opens the value it wraps.
                    theme::muted()
                } else {
                    theme::text()
                }
            }
            _ => {
                index += 1;
                while index < bytes.len() && !is_token_start(bytes[index]) {
                    index += 1;
                }
                while !text.is_char_boundary(index) {
                    index += 1;
                }
                theme::text()
            }
        };
        spans.push(Span::styled(&text[start..index], style));
    }
    Line::from(spans)
}

fn is_token_start(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'"' | b'-' | b'_' | b'{' | b'}' | b'[' | b']' | b'(' | b')' | b',' | b':'
        )
}

/// Returns the cells `start..start + width` of a styled line.
fn pan<'a>(line: &'a Line<'_>, start: usize, width: usize) -> Line<'a> {
    let end = start.saturating_add(width);
    let mut column = 0;
    let mut spans = Vec::new();
    for span in &line.spans {
        let span_start = column;
        column += span.width();
        if column <= start {
            continue;
        }
        if span_start >= end {
            break;
        }
        let visible_start = span_start.max(start);
        let visible = slice_columns(&span.content, visible_start - span_start, end - visible_start);
        spans.push(Span::styled(visible, span.style));
    }
    Line::from(spans)
}

fn paint_running(buffer: &mut Buffer, ctx: &Ctx<'_>, inner: Rect) {
    let state = ctx.state;
    let CommandExecutionState::Running { command_id, .. } = &state.execution else {
        return;
    };
    let title = state
        .commands()
        .iter()
        .find(|command| command.id == command_id)
        .map_or(command_id.as_str(), |command| command.title);
    let elapsed = state.run_duration().map(widgets::format_duration).unwrap_or_default();
    let progress = state
        .progress_message
        .as_deref()
        .unwrap_or("waiting for the first response");
    let width = usize::from(inner.width.saturating_sub(4));

    let lines = [
        Some(Line::from(vec![
            Span::styled(ctx.running_marker(), theme::bold(theme::CYAN)),
            Span::styled("  Running ", theme::muted()),
            Span::styled(truncate(title, width.saturating_sub(12)).into_owned(), theme::bright()),
        ])),
        Some(Line::from(Span::styled(
            truncate(&format!("{command_id} · {elapsed}"), width).into_owned(),
            theme::faint(),
        ))),
        Some(Line::default()),
        // The activity bar takes this row.
        None,
        Some(Line::from(Span::styled(
            truncate(progress, width).into_owned(),
            theme::muted(),
        ))),
        Some(Line::default()),
        Some(Line::from(vec![
            widgets::keycap("Esc"),
            Span::styled(" cancels", theme::faint()),
        ])),
    ];
    let top = inner.y + inner.height.saturating_sub(lines.len() as u16) / 2;
    for (offset, line) in lines.iter().enumerate() {
        let y = top + offset as u16;
        if y >= inner.bottom() {
            break;
        }
        match line {
            Some(line) => widgets::put_line_centered(buffer, inner, y, line),
            None => paint_bar(buffer, ctx, inner, y),
        }
    }
}

/// Draws an indeterminate progress bar with a highlight that keeps travelling.
fn paint_bar(buffer: &mut Buffer, ctx: &Ctx<'_>, inner: Rect, y: u16) {
    const BAND: f32 = 6.0;
    let width = BAR_MAX_WIDTH.min(inner.width.saturating_sub(6));
    let x = inner.x + (inner.width - width) / 2;
    let animated = ctx.state.motion().enabled();
    let age = ctx.phase_age(ExecutionPhase::Running).unwrap_or(0);
    let head = (age as f32 * 1.3) % (f32::from(width) + 2.0 * BAND) - BAND;
    for index in 0..width {
        let position = f32::from(index) / f32::from(width.saturating_sub(1).max(1));
        let rest = theme::mix(theme::BACKGROUND, theme::gradient(position), 0.3);
        let color = if animated {
            let strength = (1.0 - (f32::from(index) - head).abs() / BAND).max(0.0);
            theme::mix(
                rest,
                theme::mix(theme::gradient(position), theme::BRIGHT, 0.25),
                strength,
            )
        } else {
            theme::gradient(position)
        };
        widgets::put(buffer, x + index, y, theme::RULE_HEAVY, theme::colored(color), 1);
    }
}

/// Draws the idle state: three steps that track what the operator has already done.
fn paint_guide(buffer: &mut Buffer, ctx: &Ctx<'_>, inner: Rect) {
    const STEP_WIDTH: usize = 34;
    let state = ctx.state;
    let cancelled = state.execution.phase() == ExecutionPhase::Cancelled;
    let configured = !state.namesrv_addr.trim().is_empty();
    let current = match state.focus {
        FocusArea::Namesrv => 0,
        FocusArea::Search | FocusArea::CommandTree => 1,
        FocusArea::Args | FocusArea::Result => 2,
    };
    let pointer = theme::mix(
        theme::PRIMARY,
        theme::CYAN,
        crate::motion::wave(ctx.tick, 48) * state.motion().ambient(),
    );

    let heading = if cancelled {
        Line::from(vec![
            Span::styled(theme::GLYPH_STOP, theme::bold(theme::WARNING)),
            Span::styled(" Cancelled", theme::bright()),
            Span::styled("  a request the server already accepted is not undone", theme::muted()),
        ])
    } else {
        Line::from(vec![
            Span::styled(theme::GLYPH_BRAND, theme::bold(theme::gradient(0.5))),
            Span::styled(" Ready when you are", theme::bright()),
        ])
    };
    let steps = [
        if state.context_name.is_some() {
            ("NameServer fixed by context", "n")
        } else {
            ("Set the NameServer address", "n")
        },
        ("Pick a command", "/"),
        ("Fill in the parameters and run", "Enter"),
    ];
    let mut lines = vec![heading, Line::default()];
    for (index, (text, key)) in steps.into_iter().enumerate() {
        let (marker, marker_style) = if index == 0 && configured {
            (theme::GLYPH_OK, theme::bold(theme::SUCCESS))
        } else if index == current {
            (theme::GLYPH_POINTER, theme::bold(pointer))
        } else {
            (" ", theme::faint())
        };
        let text_style = if index == current {
            theme::text()
        } else {
            theme::muted()
        };
        lines.push(Line::from(vec![
            Span::styled(marker, marker_style),
            Span::styled(format!(" {} ", index + 1), theme::faint()),
            Span::styled(format!("{text:<STEP_WIDTH$}"), text_style),
            widgets::keycap(key),
        ]));
    }
    lines.push(Line::default());
    lines.push(Line::from(vec![
        widgets::keycap("F1"),
        Span::styled(" lists every shortcut", theme::faint()),
    ]));

    let block_width = lines.iter().map(Line::width).max().unwrap_or(0) as u16;
    let width = block_width.min(inner.width.saturating_sub(2));
    let x = inner.x + (inner.width - width) / 2;
    let top = inner.y + inner.height.saturating_sub(lines.len() as u16) / 2;
    for (offset, line) in lines.iter().enumerate() {
        let y = top + offset as u16;
        if y >= inner.bottom() {
            break;
        }
        widgets::put_line(buffer, x, y, line, width);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "agent-control")]
    #[test]
    fn agent_headers_use_the_executed_command_and_only_show_complete_cluster_names() {
        use ratatui::backend::TestBackend;
        use ratatui::Terminal;

        use crate::test_support::screen;
        use crate::view_model::CommandResultViewModel;

        let mut state = AppState::new(None);
        state.toggle_motion();
        state.set_search("topic.route".into());
        state.set_focus(FocusArea::Args);
        for (width, height) in [(80, 24), (160, 48)] {
            let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
            let mut view = ViewCache::default();
            let mut draw = |state: &mut AppState| {
                terminal
                    .draw(|frame| crate::ui::render(frame, state, &mut view))
                    .unwrap();
                screen(terminal.backend().buffer())
            };
            for cluster in ["east".to_string(), "very-long-".repeat(12)] {
                state.begin_agent_result(cluster.clone().try_into().unwrap());
                state.execution = CommandExecutionState::Running {
                    execution_id: 1,
                    command_id: "cluster.list".into(),
                };
                let text = draw(&mut state);
                assert!(text.contains("Agent · cluster.list"), "{text}");
                assert_eq!(text.contains("· east"), cluster == "east", "{text}");
                assert!(!text.contains("very-long-"), "{text}");
                state.set_result(
                    CommandResultViewModel::error("Failed", "no response"),
                    ResultTone::Failure,
                );
                state.execution = CommandExecutionState::Failed {
                    execution_id: 1,
                    command_id: "cluster.list".into(),
                };
                assert!(draw(&mut state).contains("Agent · cluster.list"));
                state.restore_user_result();
                assert!(!draw(&mut state).contains("Agent ·"));
            }
        }
    }

    fn plain(line: &Line<'_>) -> String {
        line.spans.iter().map(|span| span.content.as_ref()).collect()
    }

    #[test]
    fn cell_rendering_matches_ratatui_for_offset_buffers_clipping_and_alignment() {
        let area = Rect::new(7, 3, 9, 2);
        for (text, x, width) in [
            ("", 7, 4),
            ("10.1", 7, 6),
            ("ABC", 14, 3),
            ("address", 7, 4),
            ("主题A", 8, 4),
            ("a\tb", 8, 4),
            ("out", 18, 3),
        ] {
            for right in [false, true] {
                let mut expected = Buffer::empty(area);
                expected.set_style(area, Style::new().bg(theme::SELECTION));
                let mut actual = expected.clone();
                let shown = truncate(text, usize::from(width));
                let pad = if right { width - display_width(&shown) as u16 } else { 0 };
                widgets::put(&mut expected, x + pad, area.y, &shown, theme::bright(), width - pad);
                put_cell(&mut actual, x, area.y, text, width, right, theme::bright());
                assert_eq!(actual, expected, "{text:?}, right={right}");
            }
        }
    }

    #[test]
    fn json_tokens_cover_the_whole_line_and_distinguish_keys_from_values() {
        let text = r#"  "name": "broker-a", "port": 10911, "master": true, "tag": null"#;
        let line = structured_line(text);

        assert_eq!(plain(&line), text);
        let style_of = |token: &str| {
            line.spans
                .iter()
                .find(|span| span.content == token)
                .unwrap_or_else(|| panic!("missing token {token}"))
                .style
        };
        assert_eq!(style_of("\"name\""), style_of("\"port\""));
        assert_ne!(style_of("\"name\""), style_of("\"broker-a\""));
        assert_ne!(style_of("10911"), style_of("\"broker-a\""));
        assert_eq!(style_of("true"), style_of("null"));
    }

    #[test]
    fn debug_tokens_distinguish_fields_values_and_the_names_that_wrap_them() {
        let text = r#"    BrokerEntry { broker_addr: "127.0.0.1:10911", queue_id: 4, perm: ReadWrite, slave: None, at: Some(7) },"#;
        let line = structured_line(text);

        assert_eq!(plain(&line), text);
        let style_of = |token: &str| {
            line.spans
                .iter()
                .find(|span| span.content == token)
                .unwrap_or_else(|| panic!("missing token {token}"))
                .style
        };
        assert_eq!(style_of("broker_addr"), style_of("queue_id"));
        assert_ne!(style_of("broker_addr"), style_of("\"127.0.0.1:10911\""));
        assert_ne!(style_of("4"), style_of("\"127.0.0.1:10911\""));
        assert_eq!(
            style_of("BrokerEntry"),
            style_of("Some"),
            "names that only wrap a value recede"
        );
        assert_eq!(style_of("BrokerEntry"), style_of("{"));
        assert_ne!(
            style_of("ReadWrite"),
            style_of("BrokerEntry"),
            "a variant that is the value stays readable"
        );
        assert_ne!(style_of("None"), style_of("ReadWrite"));
    }

    #[test]
    fn structured_highlighting_survives_text_in_neither_notation() {
        for text in [
            "",
            "plain words, no json",
            "\"unterminated",
            "\"escape at end\\",
            "\"escaped \\\"quote\\\" inside\": 1",
            "中文 \"键\": \"值\\主\" 末尾",
            "-",
            "{[]}:,",
            "path::to::Type(_private, __x)",
            "trailing_",
        ] {
            assert_eq!(plain(&structured_line(text)), text, "{text:?}");
        }
        let long = "x".repeat(HIGHLIGHT_LIMIT + 1);
        assert_eq!(structured_line(&long).spans.len(), 1);
    }

    #[test]
    fn pan_slices_across_span_boundaries() {
        let line = Line::from(vec![Span::raw("abc"), Span::raw("defg"), Span::raw("hi")]);

        assert_eq!(plain(&pan(&line, 0, 4)), "abcd");
        assert_eq!(plain(&pan(&line, 2, 4)), "cdef");
        assert_eq!(plain(&pan(&line, 7, 10)), "hi");
        assert_eq!(plain(&pan(&line, 20, 10)), "");
    }

    #[test]
    fn summary_marks_are_colored_only_on_the_first_row_of_an_entry() {
        let first = marked("✓ topic-a", true, theme::SUCCESS);
        assert_eq!(first.spans.len(), 2);
        assert_eq!(first.spans[0].content, "✓");

        let continued = marked("rest of entry", false, theme::SUCCESS);
        assert_eq!(continued.spans.len(), 1);
        assert_eq!(marked("", true, theme::SUCCESS).spans.len(), 1);
    }

    #[test]
    fn result_layout_aligns_grid_rows_content_and_scrollbar() {
        let area = Rect::new(10, 5, 40, 12);
        let grid = ResultLayout::split(area, true, 0, false);
        assert_eq!(grid.chart, Rect::new(11, 6, 38, 0));
        assert_eq!(grid.header, Rect::new(11, 6, 38, 1));
        assert_eq!(grid.rows, Rect::new(11, 7, 38, 9));
        assert_eq!(grid.body, Rect::new(12, 7, 36, 9));
        assert_eq!(grid.scrollbar, Rect::new(49, 7, 1, 9));

        let document = ResultLayout::split(area, false, 0, false);
        assert!(document.header.is_empty());
        assert_eq!(document.body, Rect::new(12, 6, 36, 10));
        assert_eq!(document.scrollbar, Rect::new(49, 6, 1, 10));
        for height in 0..=3 {
            let short = ResultLayout::split(Rect::new(0, 0, 40, height), true, 0, false);
            assert_eq!(short.body.height, 0);
            assert!(short.scrollbar.is_empty());
        }
        assert!(ResultLayout::split(Rect::default(), true, 0, false).body.is_empty());
    }
}
