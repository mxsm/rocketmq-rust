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

//! Cluster membership and a shared scale for inbound and outbound TPS.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Stylize;
use ratatui::text::Line;
use ratatui::text::Span;

use super::effects;
use super::put_cell;
use super::theme;
use super::widgets;
use super::Ctx;
use super::HitTarget;
use super::ViewCache;
use crate::result_view::BrokerMap;
use crate::result_view::ColumnWindow;
use crate::text::display_width;
use crate::text::truncate;
use crate::view_model::Rate;

pub(super) const ICON_WIDTH: u16 = 92;
/// Leave room for a full u64 instance ID and markers even with many brokers.
const BROKER_WIDTH: u16 = 27;

pub(super) fn paint(
    buffer: &mut Buffer,
    ctx: &Ctx<'_>,
    area: Rect,
    map: &BrokerMap,
    execution_id: u64,
    cursor: usize,
    view: &mut ViewCache,
) {
    let (cluster, position) = map.cluster(cursor);
    let brokers = &cluster.brokers;
    let selected = &map.rows[cursor];
    let count = brokers.len().min(usize::from(area.width / BROKER_WIDTH));
    let start = window_start(position.broker, count, brokers.len());
    let range = if brokers.len() == 1 {
        "1 broker".to_owned()
    } else if count == brokers.len() {
        format!("{count} brokers")
    } else {
        format!("{}–{} / {} brokers", start + 1, start + count, brokers.len())
    };
    let mut info = format!("Cluster {}/{}  ·  {range}", position.cluster + 1, map.cluster_count());
    if area.width >= ICON_WIDTH {
        let noun = if cluster.instances == 1 {
            "instance"
        } else {
            "instances"
        };
        info.push_str(&format!("  ·  {} {noun}", cluster.instances));
    }
    widgets::put(buffer, area.x + 1, area.y, "Broker map", theme::bold(theme::CYAN), 10);
    widgets::put_line_right(
        buffer,
        area.x + 12,
        area.right() - 1,
        area.y,
        &Line::styled(info, theme::muted()),
    );

    let root = Line::from(vec![
        Span::styled(" ◆ ", theme::bold(theme::CYAN)),
        Span::styled(
            truncate(&selected.cluster, usize::from(area.width - 6)),
            theme::bright(),
        ),
        Span::raw(" "),
    ])
    .bg(theme::SURFACE_RAISED);
    widgets::put_line_centered(buffer, area, area.y + 1, &root);
    let icons = area.width >= ICON_WIDTH;
    let label_y = area.bottom() - 4;
    let branch_y = label_y - if icons { 3 } else { 1 };
    for y in area.y + 2..branch_y {
        widgets::put(buffer, center(area), y, "│", theme::accent(), 1);
    }

    let slots = branches(buffer, area, branch_y, count);
    for (i, (slot, broker)) in slots.into_iter().zip(&brokers[start..]).enumerate() {
        let current = start + i == position.broker;
        if icons {
            server(buffer, slot, label_y - 2, current);
        }
        let name = truncate(&map.rows[broker.indices[0]].broker, usize::from(slot.width - 2));
        let style = if current { theme::accent() } else { theme::text() };
        widgets::put_line_centered(buffer, slot, label_y, &Line::styled(name, style));

        let capacity = usize::from((slot.width - 2) / broker.pitch);
        let len = broker.indices.len().min(capacity);
        let first = if current {
            window_start(position.instance, len, broker.indices.len())
        } else {
            0
        };
        let mut span = slot;
        span.width = (len as u16).saturating_mul(broker.pitch.max(10)).min(slot.width - 2);
        span.x = center(slot) - span.width / 2;
        let y = label_y + 2;
        if first > 0 {
            widgets::put(buffer, span.x - 1, y, "‹", theme::muted(), 1);
        }
        if first + len < broker.indices.len() {
            widgets::put(buffer, span.right(), y, "›", theme::muted(), 1);
        }
        let nodes = branches(buffer, span, y - 1, len);
        for (node, &row) in nodes.into_iter().zip(&broker.indices[first..]) {
            let is_selected = row == cursor;
            let marker = if is_selected {
                theme::GLYPH_POINTER
            } else {
                theme::GLYPH_RING
            };
            let text = format!("{marker} #{}", map.rows[row].broker_id);
            let width = display_width(&text) as u16;
            let x = center(node) - width / 2;
            let hit = Rect::new(x, y, width, 1);
            view.register(hit, HitTarget::ChartRow { execution_id, row });
            let style = if is_selected {
                effects::fill(buffer, hit, theme::SELECTION);
                theme::bright()
            } else if ctx.hovered(hit) {
                effects::fill(buffer, hit, theme::SURFACE_RAISED);
                theme::bold(theme::CYAN)
            } else {
                theme::muted()
            };
            widgets::put(buffer, x, y, &text, style, width);
        }
    }
}

fn window_start(selected: usize, visible: usize, total: usize) -> usize {
    selected.saturating_sub(visible / 2).min(total - visible)
}

fn center(area: Rect) -> u16 {
    area.x + area.width / 2
}

/// Split a parent into equal slots and connect their centers on a single line.
fn branches(buffer: &mut Buffer, area: Rect, y: u16, count: usize) -> Vec<Rect> {
    let x = |i: usize| area.x + (i * usize::from(area.width) / count) as u16;
    let slots = (0..count)
        .map(|i| Rect::new(x(i), y, x(i + 1) - x(i), 1))
        .collect::<Vec<_>>();
    let style = theme::colored(theme::SELECTION_EDGE);
    if count == 1 {
        widgets::put(buffer, center(area), y, "│", style, 1);
        return slots;
    }
    for col in center(slots[0])..center(slots[count - 1]) {
        widgets::put(buffer, col, y, "─", style, 1);
    }
    widgets::put(buffer, center(area), y, "┴", style, 1);
    for (index, &slot) in slots.iter().enumerate() {
        let glyph = if index == 0 {
            "╭"
        } else if index + 1 == count {
            "╮"
        } else if center(slot) == center(area) {
            "┼"
        } else {
            "┬"
        };
        widgets::put(buffer, center(slot), y, glyph, style, 1);
    }
    slots
}

fn server(buffer: &mut Buffer, slot: Rect, y: u16, selected: bool) {
    let face = if selected { theme::PRIMARY } else { theme::CYAN };
    let side = if selected {
        theme::SELECTION_EDGE
    } else {
        theme::mix(face, theme::BACKGROUND, 0.5)
    };
    for row in y..y + 2 {
        let line = Line::from(vec![
            Span::styled("▐", theme::colored(side)),
            Span::styled("▪ ━━ ", theme::bold(theme::BACKGROUND).bg(face)),
            Span::styled("▌", theme::colored(side)),
        ]);
        widgets::put_line_centered(buffer, slot, row, &line);
    }
}

/// Compact the eight original columns so both directions fit even at 72 inner cells.
/// Horizontal movement still advances by one original field.
pub(super) fn columns(first: usize, width: u16) -> ColumnWindow {
    let extra = width.saturating_sub(70);
    let cluster = 7 + (extra / 4).min(7);
    let broker = 8 + (extra / 8).min(10);
    let id = 2 + (extra / 12).min(5);
    let address = 16 + (extra / 10).min(12);
    let version = 5 + (extra / 15).min(3);
    let tps = (width - 7 - cluster - broker - id - address - version - 6) / 2;
    let widths = [cluster, broker, id, address, version, tps, tps, 6];
    ColumnWindow {
        columns: widths.into_iter().enumerate().skip(first).collect(),
        hidden_left: first > 0,
        hidden_right: false,
    }
}

pub(super) fn paint_rate(buffer: &mut Buffer, cell: Rect, map: &BrokerMap, row: usize, column: usize) {
    let (rate, color) = if column == 5 {
        (map.rows[row].input, theme::CYAN)
    } else {
        (map.rows[row].output, theme::PRIMARY)
    };
    let Some(rate) = rate else {
        put_cell(buffer, cell.x, cell.y, "—", cell.width, true, theme::muted());
        return;
    };
    let digits = (cell.width / 2).clamp(6, 10);
    let width = cell.width - digits - 1;
    let units = bar_units(rate, map.maximum, width);
    const PARTS: [&str; 9] = ["░", "▏", "▎", "▍", "▌", "▋", "▊", "▉", "█"];
    for step in 0..width {
        let level = units.saturating_sub(u32::from(step) * 8).min(8);
        let style = theme::colored(if level == 0 { theme::BORDER } else { color });
        widgets::put(buffer, cell.x + step, cell.y, PARTS[level as usize], style, 1);
    }
    let value = rate.value();
    let mut label = value.to_string();
    if label.len() > usize::from(digits) {
        label = format!("{value:.1e}");
        if label.len() > usize::from(digits) {
            label = format!("{value:.0e}");
        }
    }
    put_cell(
        buffer,
        cell.right() - digits,
        cell.y,
        &label,
        digits,
        true,
        theme::bold(color),
    );
}

fn bar_units(rate: Rate, maximum: Option<Rate>, width: u16) -> u32 {
    if rate.value() == 0.0 {
        return 0;
    }
    // Normalize before multiplication to keep even the largest finite rate in range.
    let fraction = rate.value() / maximum.unwrap_or(rate).value();
    ((fraction * f64::from(width) * 8.0).round() as u32).max(1)
}
