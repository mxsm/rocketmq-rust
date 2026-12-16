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
use ratatui::style::Color;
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
use crate::state::Overlay;
use crate::text::display_width;
use crate::text::truncate;
use crate::view_model::Rate;

// Alternate neighboring cells so square glyphs remain separate in fonts
// whose filled squares extend to both edges of the character cell.
const INBOUND: [Color; 2] = [Color::Rgb(35, 244, 241), Color::Rgb(13, 199, 223)];
const OUTBOUND: [Color; 2] = [Color::Rgb(236, 151, 255), Color::Rgb(193, 105, 237)];
const OUTLINE: Color = Color::Rgb(119, 141, 173);
pub(super) const ICON_WIDTH: u16 = 92;
const ICON_ROWS: u16 = 5;

pub(super) fn height(width: u16, available: u16) -> u16 {
    match (width >= ICON_WIDTH, available) {
        (true, 16..) => 16,
        (true, 12..) => 12,
        (true, 10..) => 10,
        _ => 9,
    }
}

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
    let mut info = if map.cluster_count() == 1 {
        range
    } else {
        format!(
            "Cluster {}/{}  ·  {range}  ·  All clusters below",
            position.cluster + 1,
            map.cluster_count()
        )
    };
    if area.width >= ICON_WIDTH {
        let noun = if cluster.instances == 1 {
            "instance"
        } else {
            "instances"
        };
        info.push_str(&format!("  ·  {} {noun}", cluster.instances));
    }
    let title = theme::bold(theme::CYAN);
    widgets::put(buffer, area.x + 1, area.y, "Broker map", title, 10);
    let rule = area.width.saturating_sub(display_width(&info) as u16 + 15);
    widgets::put(
        buffer,
        area.x + 12,
        area.y,
        &"─".repeat(usize::from(rule)),
        theme::colored(theme::CYAN),
        rule,
    );
    widgets::put_line_right(
        buffer,
        area.x + 13,
        area.right() - 1,
        area.y,
        &Line::styled(info, title),
    );

    let framed = area.height == 16;
    let icons = area.height >= 10;
    for y in (area.y + 2..area.bottom() - 1).step_by(2) {
        for x in (area.x + 2..area.right() - 1).step_by(4) {
            widgets::put(buffer, x, y, "·", theme::colored(theme::SURFACE_RAISED), 1);
        }
    }
    let root = Line::from(vec![
        Span::styled("◊  ", title),
        Span::styled(
            truncate(&selected.cluster, usize::from(area.width - 9)),
            theme::bright(),
        ),
    ]);
    let root_y = area.y + if framed || !icons { 2 } else { 1 };
    label(buffer, area, root_y, root, theme::CYAN, framed || !icons);
    let branch_y = root_y + if framed || !icons { 2 } else { 1 };
    let node_y = area.bottom() - 2;
    let label_y = node_y - if framed { 3 } else { 2 };
    let slots = branches(buffer, area, branch_y, count);
    for (i, (slot, broker)) in slots.into_iter().zip(&brokers[start..]).enumerate() {
        let current = start + i == position.broker;
        if icons {
            let rows = label_y - branch_y - 1 - u16::from(framed);
            let icon = Rect::new(slot.x, branch_y + 1, slot.width, rows);
            let can_draw = rows == ICON_ROWS && ctx.state.overlay() == Overlay::None;
            if !can_draw || !view.icons.place(buffer, icon, current) {
                server(buffer, icon, current);
            }
        }
        let name = truncate(&map.rows[broker.indices[0]].broker, usize::from(slot.width - 6));
        let color = if current { OUTBOUND[0] } else { theme::CYAN };
        let style = if framed { theme::bright() } else { theme::bold(color) };
        label(buffer, slot, label_y, Line::styled(name, style), color, framed);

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
        let y = node_y;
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
                theme::bold(theme::TEXT)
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

fn label(buffer: &mut Buffer, slot: Rect, y: u16, name: Line<'_>, color: Color, framed: bool) {
    // A variation selector can widen the preceding character when the
    // entire line is measured. Keep even these labels inside their slot.
    let width = name.width().min(usize::from(slot.width.saturating_sub(4))) as u16 + 4;
    let x = center(slot) - width / 2;
    let style = theme::colored(color);
    if framed {
        let line = "─".repeat(usize::from(width - 2));
        widgets::put(buffer, x, y - 1, &format!("╭{line}╮"), style, width);
        widgets::put(buffer, x, y + 1, &format!("╰{line}╯"), style, width);
        widgets::put(buffer, center(slot), y + 1, "┬", style, 1);
    }
    let edge = if framed { "│" } else { " " };
    widgets::put(buffer, x, y, &format!("{edge} "), style, 2);
    widgets::put_line(buffer, x + 2, y, &name, width - 4);
    widgets::put(buffer, x + width - 2, y, &format!(" {edge}"), style, 2);
}

fn server(buffer: &mut Buffer, area: Rect, selected: bool) {
    let face = if selected { theme::PRIMARY } else { theme::CYAN };
    let side = if selected {
        theme::SELECTION_EDGE
    } else {
        theme::mix(face, theme::BACKGROUND, 0.5)
    };
    let y = area.y + (area.height - 3) / 2;
    if area.height >= ICON_ROWS {
        widgets::put_line_centered(buffer, area, y - 1, &Line::styled("▗▄▄▄▄▄▖", theme::colored(face)));
        widgets::put_line_centered(buffer, area, y + 3, &Line::styled("▝▀▀▀▀▀▘", theme::colored(side)));
    }
    for row in y..y + 3 {
        let line = Line::from(vec![
            Span::styled("▐", theme::colored(side)),
            Span::styled("▪ ━━ ", theme::bold(theme::BACKGROUND).bg(face)),
            Span::styled("▌", theme::colored(side)),
        ]);
        widgets::put_line_centered(buffer, area, row, &line);
    }
}

/// Project the unmodified source cells into the six fields of the map.
pub(super) fn columns(map: &BrokerMap, width: u16) -> (ColumnWindow, u16) {
    let gap = if width >= 90 { 2 } else { 1 };
    let extra = width.saturating_sub(70);
    let broker = 8 + (extra / 10).min(10);
    let id = 2 + (extra / 18).min(5);
    let address = 16 + (extra / 10).min(14);
    let tps = (width - 5 * gap - broker - id - address - 8) / 2;
    let widths = [broker, id, address, tps, tps, 8];
    let window = ColumnWindow {
        columns: BrokerMap::COLUMNS
            .into_iter()
            .zip(widths)
            .skip(map.first_column)
            .collect(),
        hidden_left: map.first_column > 0,
        hidden_right: false,
    };
    (window, gap)
}

pub(super) fn paint_state(buffer: &mut Buffer, area: Rect, active: &str) {
    if active == "true" {
        widgets::put(
            buffer,
            area.x,
            area.y,
            "● Active",
            theme::bold(theme::SUCCESS),
            area.width,
        );
    } else {
        // A missing runtime sample can also yield false. Keep the source value neutral.
        widgets::put(buffer, area.x, area.y, active, theme::muted(), area.width);
    }
}

pub(super) fn paint_rate(buffer: &mut Buffer, cell: Rect, map: &BrokerMap, row: usize, column: usize) {
    let (rate, colors) = if column == 5 {
        (map.rows[row].input, INBOUND)
    } else {
        (map.rows[row].output, OUTBOUND)
    };
    let Some(rate) = rate else {
        put_cell(buffer, cell.x, cell.y, "—", cell.width, true, theme::muted());
        return;
    };
    let digits = (cell.width / 3).clamp(7, 14);
    let width = (cell.width - digits - 1).min(24);
    let filled = filled_cells(rate, map.maximum, width);
    for step in 0..width {
        let (glyph, color) = if step < filled {
            ("■", colors[usize::from(step % 2)])
        } else {
            ("□", OUTLINE)
        };
        widgets::put(buffer, cell.x + step, cell.y, glyph, theme::colored(color), 1);
    }
    let label = rate_label(rate.value(), usize::from(digits));
    put_cell(
        buffer,
        cell.right() - digits,
        cell.y,
        &label,
        digits,
        true,
        theme::bright(),
    );
}

fn rate_label(value: f64, digits: usize) -> String {
    let number = value.to_string();
    let whole = number.find('.').unwrap_or(number.len());
    let mut label = String::with_capacity(number.len() + whole / 3);
    for (i, digit) in number.char_indices() {
        if i > 0 && i < whole && (whole - i).is_multiple_of(3) {
            label.push(',');
        }
        label.push(digit);
    }
    if label.len() <= digits {
        label
    } else if number.len() <= digits {
        number
    } else {
        let compact = format!("{value:.1e}");
        if compact.len() <= digits {
            compact
        } else {
            format!("{value:.0e}")
        }
    }
}

fn filled_cells(rate: Rate, maximum: Option<Rate>, width: u16) -> u16 {
    if rate.value() == 0.0 {
        return 0;
    }
    // Divide before multiplying and keep even a very small positive rate visible.
    let fraction = rate.value() / maximum.unwrap_or(rate).value();
    ((fraction * f64::from(width)).round() as u16).max(1)
}
