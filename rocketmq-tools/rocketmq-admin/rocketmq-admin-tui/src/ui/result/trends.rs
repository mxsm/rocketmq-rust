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

//! Lag history and the matching, independently navigable series list.

mod plot;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::Line;
use ratatui::Frame;

use super::put_cell;
use crate::monitoring::History;
use crate::monitoring::Reading;
use crate::monitoring::Series;
use crate::text::display_width;
use crate::text::escape_line;
use crate::text::truncate;
use crate::ui::effects;
use crate::ui::theme;
use crate::ui::widgets;
use crate::ui::Ctx;
use crate::ui::HitTarget;
use crate::ui::ViewCache;

#[derive(Clone, Copy, Debug)]
pub(super) struct Layout {
    banner: Rect,
    chart: Rect,
    groups: Rect,
    pub(super) rows: Rect,
}

impl Layout {
    pub(super) fn new(area: Rect, wide: bool) -> Option<Self> {
        if !wide || area.width < 74 || area.height < 16 {
            return None;
        }
        // At minimum height: a progress line, eight metric lines inside
        // the plot border, and a column header with two selectable rows.
        let banner = Rect { height: 1, ..area };
        let chart = Rect {
            y: banner.bottom(),
            height: ((u32::from(area.height) * 3 / 5) as u16).max(10),
            ..area
        };
        let groups = Rect {
            y: chart.bottom(),
            height: area.bottom() - chart.bottom(),
            ..area
        };
        let inner = widgets::inset(groups);
        let header = if inner.height >= 6 { 2 } else { 1 };
        let rows = Rect {
            y: inner.y + header,
            height: inner.height - header,
            ..inner
        };
        Some(Self {
            banner,
            chart,
            groups,
            rows,
        })
    }
}

pub(super) fn paint(frame: &mut Frame, ctx: &Ctx<'_>, layout: Layout, history: &History, view: &mut ViewCache) {
    let state = ctx.state;
    let index = state.trend.selected;
    let selected = &history.series()[index];
    let focused = state.focus == super::FocusArea::Result;
    let edge = if focused {
        theme::CYAN
    } else {
        theme::mix(theme::BORDER, theme::CYAN, 0.55)
    };
    let status = super::status(ctx, usize::from(layout.chart.width) - 22);
    let title_width = usize::from(layout.chart.width).saturating_sub(status.as_ref().map_or(0, Line::width) + 6);
    let title = format!(
        "Lag history  /  {}  /  {}",
        escape_line(&selected.group),
        escape_line(&selected.topic)
    );
    let mut chart = widgets::pane(edge).title_top(Line::styled(
        format!(" {} ", truncate(&title, title_width)),
        theme::bold(theme::CYAN),
    ));
    if let Some(status) = status {
        chart = chart.title_top(status.right_aligned());
    }
    let position = format!(" series {}/{} ", index + 1, history.series().len());
    let groups = widgets::pane(edge)
        .title_top(Line::styled(" Consumer groups ", theme::bold(theme::CYAN)))
        .title_bottom(Line::styled(position, theme::faint()).right_aligned());
    frame.render_widget(chart, layout.chart);
    frame.render_widget(groups, layout.groups);
    for area in [layout.banner, layout.chart, layout.groups] {
        view.register(area, HitTarget::Result);
    }
    let buffer = frame.buffer_mut();
    progress(buffer, layout.banner, history, state.result_zoom);
    let inner = widgets::inset(layout.chart);
    let metrics_width = (inner.width / 5).clamp(24, 36);
    let metrics = Rect {
        x: inner.right() - metrics_width,
        width: metrics_width,
        ..inner
    };
    let plot = Rect {
        width: inner.width - metrics_width,
        ..inner
    };
    plot::paint(buffer, plot, &history.samples(index));
    stats(buffer, metrics, selected);
    list(buffer, ctx, layout, history, view);
}

fn progress(buffer: &mut Buffer, area: Rect, history: &History, zoom: bool) {
    let (completed, rounds) = history.progress();
    let percent = u64::from(completed) * 100 / u64::from(rounds.max(1));
    let text = format!("{completed}/{rounds} · {percent}%");
    let right = area.right() - 1;
    let end = right - display_width(&text) as u16;
    widgets::put(buffer, end, area.y, &text, theme::bright(), right - end);
    let millis = history.interval_millis();
    let interval = if millis.is_multiple_of(1000) {
        format!("{} s", millis / 1000)
    } else {
        format!("{millis} ms")
    };
    let heading = "Consumer  ›  Start Monitoring    │    ";
    let prefix = if zoom && display_width(heading) + interval.len() + 24 <= usize::from(end - area.x) {
        heading
    } else {
        ""
    };
    let label = format!("{prefix}Interval {interval}");
    let x = widgets::put(buffer, area.x + 2, area.y, &label, theme::accent(), end - area.x - 5);
    let length = (end.saturating_sub(x + 4)).min(32);
    let filled = (u64::from(length) * u64::from(completed) / u64::from(rounds.max(1))) as u16;
    for i in 0..length {
        let color = if i < filled { theme::CYAN } else { theme::SURFACE_RAISED };
        widgets::put(buffer, end - length + i - 1, area.y, "■", theme::colored(color), 1);
    }
}

fn number(value: i64) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + 7);
    if value < 0 {
        out.push('−');
    }
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn stats(buffer: &mut Buffer, area: Rect, series: &Series) {
    for y in area.y..area.bottom() {
        widgets::put(buffer, area.x, y, "│", theme::colored(theme::BORDER), 1);
    }
    let x = area.x + 2;
    let width = area.width - 3;
    let y = area.y + area.height.saturating_sub(8) / 6;
    widgets::put(buffer, x, y, "PENDING", theme::accent(), width);
    put_cell(
        buffer,
        x,
        y + 1,
        &series.lag.text(|l| number(l.total)),
        width,
        false,
        theme::bold(theme::CYAN),
    );
    let change_color = match series.delta {
        Some(delta) if delta < 0 => theme::SUCCESS,
        Some(delta) if delta > 0 => theme::WARNING,
        _ => theme::MUTED,
    };
    let mut change = series.change();
    if display_width(&change) + 17 <= usize::from(width) {
        change.push_str(" since last round");
    }
    put_cell(buffer, x, y + 2, &change, width, false, theme::colored(change_color));
    let gap = (area.bottom() - y - 8) / 5;
    widgets::put(
        buffer,
        x,
        y + 3 + gap,
        &"┄".repeat(usize::from(width)),
        theme::colored(theme::BORDER),
        width,
    );
    let subscription_color = match series.clients {
        Reading::Value(clients) if clients.consistent == Some(true) => theme::SUCCESS,
        Reading::Value(clients) if clients.consistent == Some(false) => theme::WARNING,
        Reading::Failed => theme::DANGER,
        _ => theme::MUTED,
    };
    let labels = [
        ("Peak", series.peak.map_or_else(|| "—".into(), number), theme::WARNING),
        ("Max / queue", series.lag.text(|l| number(l.single)), theme::BRIGHT),
        ("Clients", series.clients.text(|c| c.count.to_string()), theme::BRIGHT),
        ("Subscription", series.subscription(), subscription_color),
    ];
    for (i, (label, value, color)) in labels.into_iter().enumerate() {
        let line = y + 4 + 2 * gap + i as u16 * (gap + 1);
        let len = label.len() as u16;
        widgets::put(buffer, x, line, label, theme::text(), len);
        put_cell(
            buffer,
            x + len + 1,
            line,
            &value,
            width - len - 1,
            true,
            theme::bold(color),
        );
    }
}

fn list(buffer: &mut Buffer, ctx: &Ctx<'_>, layout: Layout, history: &History, view: &mut ViewCache) {
    let rows = layout.rows;
    let state = ctx.state;
    let Some(execution_id) = state.execution.execution_id() else {
        return;
    };
    let top = state.trend.top;
    let width = rows.width;
    // The numeric widths stay aligned with the headers as the pane resizes.
    let numeric = if width >= 94 { [12, 12, 8] } else { [9, 9, 7] };
    let room = width - 9 - numeric.iter().sum::<u16>();
    let group = (room / 3).min(38);
    let topic = (room / 3).min(42);
    let widths = [group, topic, room - group - topic, numeric[0], numeric[1], numeric[2]];
    let header = layout.groups.y + 1;
    let single = if width >= 94 { "Max / queue" } else { "Max / Q" };
    let mut x = rows.x + 2;
    for (i, label) in ["Group", "Topic", "Trend", "Pending", single, "Clients"]
        .into_iter()
        .enumerate()
    {
        put_cell(buffer, x, header, label, widths[i], i >= 3, theme::accent());
        x += widths[i] + 1;
    }
    if rows.y > header + 1 {
        widgets::put(
            buffer,
            rows.x,
            header + 1,
            &"─".repeat(usize::from(width)),
            theme::colored(theme::BORDER),
            width,
        );
    }
    for (index, series) in history
        .series()
        .iter()
        .enumerate()
        .skip(top)
        .take(usize::from(rows.height))
    {
        let row = Rect {
            y: rows.y + (index - top) as u16,
            height: 1,
            ..rows
        };
        view.register(
            row,
            HitTarget::TrendRow {
                execution_id,
                row: index,
            },
        );
        let chosen = index == state.trend.selected;
        let fill = if chosen {
            theme::SELECTION
        } else if ctx.hovered(row) {
            theme::SURFACE_RAISED
        } else if index % 2 == 1 {
            theme::STRIPE
        } else {
            theme::BACKGROUND
        };
        effects::fill(buffer, row, fill);
        if chosen {
            widgets::put(buffer, row.x, row.y, theme::GLYPH_POINTER, theme::bright(), 1);
        }
        let style = if chosen { theme::bright() } else { theme::text() };
        let labels = [
            escape_line(&series.group),
            escape_line(&series.topic),
            "".into(),
            series.lag.text(|l| number(l.total)).into(),
            series.lag.text(|l| number(l.single)).into(),
            series.clients.text(|c| c.count.to_string()).into(),
        ];
        let mut x = row.x + 2;
        for (i, label) in labels.iter().enumerate() {
            if i == 2 {
                plot::spark(
                    buffer,
                    Rect {
                        x,
                        width: widths[i],
                        ..row
                    },
                    &history.samples(index),
                );
            } else {
                put_cell(buffer, x, row.y, label, widths[i], i >= 3, style);
            }
            x += widths[i] + 1;
        }
    }
    widgets::scrollbar(
        buffer,
        rows.right(),
        rows.y,
        rows.height,
        history.series().len(),
        usize::from(rows.height),
        top,
        theme::CYAN,
    );
}
