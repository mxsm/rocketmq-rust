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

//! Queue bars share one scale and point directly at the source grid rows.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::Line;
use ratatui::text::Span;

use super::effects;
use super::theme;
use super::widgets;
use super::Ctx;
use super::HitTarget;
use super::ViewCache;
use crate::result_view::QueueSnapshot;
use crate::text::display_width;
use crate::text::truncate;

/// One cell for the column and at least one for separation, even in a dense topic.
const MIN_PITCH: u16 = 2;
const AXIS_WIDTH: u16 = 7;

pub(super) fn paint(
    buffer: &mut Buffer,
    ctx: &Ctx<'_>,
    area: Rect,
    snapshot: &QueueSnapshot,
    execution_id: u64,
    cursor: usize,
    view: &mut ViewCache,
) {
    let Some((topic, selected)) = snapshot.topic(cursor) else {
        return;
    };
    let plot = Rect::new(
        area.x + AXIS_WIDTH,
        area.y + 3,
        area.width - AXIS_WIDTH - 1,
        area.height - 5,
    );
    let count = topic.len().min(usize::from(plot.width / MIN_PITCH));
    let start = selected.saturating_sub(count / 2).min(topic.len() - count);
    let visible = &topic[start..start + count];
    let rows = &snapshot.metrics.rows;
    let position = if count < topic.len() {
        format!("{}–{} / {} queues", start + 1, start + count, topic.len())
    } else {
        format!("{count} queues")
    };
    header(buffer, area, snapshot, cursor, &position);

    // Strict comparison gives the first bar precedence on a tie. Zero lag has no peak.
    let mut maximum = 0;
    let mut peak = None;
    for (i, &row) in visible.iter().enumerate() {
        let Some(diff) = rows[row].diff else { continue };
        let value = diff.max(0) as u64;
        if value > maximum {
            maximum = value;
            peak = Some(i);
        }
    }
    axes(buffer, plot, maximum);
    // Divide the available cells proportionally so no spare columns accumulate at the end.
    let x = |i: usize| plot.x + (i * usize::from(plot.width) / count) as u16;
    let mut broker_start = 0;
    for (i, &index) in visible.iter().enumerate() {
        let row = &rows[index];
        let slot = Rect::new(x(i), plot.y, x(i + 1) - x(i), plot.height);
        let center = slot.x + slot.width / 2;
        let is_selected = index == cursor;
        let target = HitTarget::ChartRow {
            execution_id,
            row: index,
        };
        let hit = Rect {
            height: slot.height + 1,
            ..slot
        };
        view.register(hit, target);
        if is_selected || ctx.hovered(hit) {
            effects::fill(
                buffer,
                hit,
                if is_selected {
                    theme::SELECTION
                } else {
                    theme::SURFACE_RAISED
                },
            );
        }
        if let Some(diff) = row.diff {
            bar(buffer, slot, bar_units(diff, maximum, plot.height), peak == Some(i));
        } else {
            // A measured zero leaves an empty slot. Mark a missing sample explicitly.
            widgets::put(buffer, center, plot.bottom() - 1, "—", theme::bold(theme::WARNING), 1);
        }
        if peak == Some(i) {
            let value = maximum.to_string();
            let left_space = value.len() as u16 + 2 > plot.right() - center;
            let (x, label) = if left_space {
                (center - value.len() as u16 - 1, format!("{value} ▼"))
            } else {
                (center, format!("▼ {value}"))
            };
            let width = display_width(&label) as u16;
            widgets::put(buffer, x, plot.y - 1, &label, theme::bold(theme::WARNING), width);
            view.register(Rect::new(x, plot.y - 1, width, 1), target);
        }
        if slot.width >= 4 {
            let text = format!("Q{:02}", row.queue_id);
            let label = truncate(&text, usize::from(slot.width - 1));
            let style = if is_selected { theme::bright() } else { theme::muted() };
            widgets::put_line_centered(buffer, slot, plot.bottom(), &Line::styled(label, style));
        } else if is_selected {
            widgets::put(buffer, center, plot.bottom(), "▲", theme::bright(), 1);
        }

        if i + 1 == count || rows[visible[i + 1]].broker_name != row.broker_name {
            let mut span = Rect::new(x(broker_start), plot.bottom() + 1, x(i + 1) - x(broker_start), 1);
            if broker_start != 0 {
                widgets::put(buffer, span.x, span.y, "│", theme::colored(theme::BORDER), 1);
                span.x += 1;
                span.width -= 1;
            }
            let name = truncate(&row.broker_name, usize::from(span.width));
            let active = (broker_start..=i).contains(&(selected - start));
            let style = if active { theme::accent() } else { theme::muted() };
            widgets::put_line_centered(buffer, span, span.y, &Line::styled(name, style));
            broker_start = i + 1;
        }
    }
}

fn header(buffer: &mut Buffer, area: Rect, snapshot: &QueueSnapshot, cursor: usize, range: &str) {
    let row = &snapshot.metrics.rows[cursor];
    let width = area.width - 2;
    let x = area.x + 1;
    let y = area.y;
    let heading = "Queue lag";
    let names = usize::from(width).saturating_sub(heading.len() + display_width(range) + 7);
    let group = truncate(&snapshot.metrics.consumer_group, names / 2);
    let topic = truncate(&row.topic, names - display_width(&group));
    let line = Line::from(vec![
        Span::styled(heading, theme::bold(theme::CYAN)),
        Span::styled("  ", theme::text()),
        Span::styled(group, theme::muted()),
        Span::styled(" › ", theme::faint()),
        Span::styled(topic, theme::bright()),
    ]);
    widgets::put_line(buffer, x, y, &line, width);
    widgets::put_line_right(buffer, x, x + width, y, &Line::styled(range, theme::muted()));

    let value = match row.diff {
        Some(diff) => format!("  Q{:02}   Diff {diff}", row.queue_id),
        None => format!("  Q{:02}   Diff —", row.queue_id),
    };
    let broker = truncate(&row.broker_name, usize::from(width) - display_width(&value) - 2);
    let line = Line::from(vec![
        Span::styled("▸ ", theme::accent()),
        Span::styled(broker, theme::bright()),
        Span::styled(value, theme::accent()),
    ]);
    widgets::put_line(buffer, x, y + 1, &line, width);
}

fn axes(buffer: &mut Buffer, plot: Rect, maximum: u64) {
    for n in 0..plot.height {
        let y = plot.y + n;
        if n % 2 == 0 {
            for x in (plot.x..plot.right()).step_by(2) {
                widgets::put(buffer, x, y, "·", theme::colored(theme::BORDER), 1);
            }
        }
        let value = maximum as u128 * u128::from(plot.height - n);
        if maximum != 0 && value.is_multiple_of(u128::from(plot.height)) && (n == 0 || n == plot.height / 2) {
            let tick = value / u128::from(plot.height);
            let label = if tick < 100_000 {
                format!("{tick:>5}")
            } else {
                format!("{tick:>5.0e}")
            };
            widgets::put(buffer, plot.x - 6, y, &label, theme::faint(), 5);
        }
    }
    widgets::put(buffer, plot.x - 2, plot.bottom(), "0", theme::faint(), 1);
}

/// Compute eighth-cell heights with a wide product, preserving even very small positive lags.
fn bar_units(diff: i64, maximum: u64, height: u16) -> u32 {
    if maximum == 0 {
        return 0;
    }
    (diff.max(0) as u128 * u128::from(height) * 8).div_ceil(u128::from(maximum)) as u32
}

fn bar(buffer: &mut Buffer, slot: Rect, units: u32, peak: bool) {
    const BLOCKS: [&str; 9] = [" ", "▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"];
    let width = (slot.width - 1).min(9);
    let x = slot.x + (slot.width - width).div_ceil(2);
    for n in 0..slot.height {
        let level = units.saturating_sub(u32::from(n) * 8).min(8);
        if level == 0 {
            break;
        }
        let color = if peak {
            theme::WARNING
        } else {
            theme::gradient(1.0 - f32::from(n) / f32::from(slot.height - 1))
        };
        let y = slot.bottom() - n - 1;
        for column in x..x + width {
            widgets::put(buffer, column, y, BLOCKS[level as usize], theme::colored(color), 1);
        }
    }
}
