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

//! A terminal cell holds two columns of four Braille dots. The x axis always
//! measures rounds, including holes, even when the time between samples varies.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Color;

use super::number;
use crate::monitoring::Samples;
use crate::ui::theme;
use crate::ui::widgets;

/// A round maps to exactly one dot column. There are always at least 60
/// columns at the minimum chart width, so two rounds cannot share a dot.
fn position(index: usize, count: usize, span: usize) -> usize {
    if count == 1 {
        span
    } else {
        (index * span + (count - 1) / 2) / (count - 1)
    }
}

#[derive(Clone, Copy)]
struct Dot {
    height: u32,
    isolated: bool,
}

/// Interpolate only between consecutive measurements. Returning a hole for
/// every other column keeps isolated values from acquiring an artificial area.
fn column(values: &[Option<i64>], x: usize, span: usize, scale: i128, height: u32) -> Option<Dot> {
    let last = values.len() - 1;
    let nearest = (x * last + span / 2) / span;
    if x == position(nearest, values.len(), span) {
        let value = i128::from(values[nearest]?.max(0));
        let isolated =
            (nearest == 0 || values[nearest - 1].is_none()) && (nearest == last || values[nearest + 1].is_none());
        return Some(Dot {
            height: (value * i128::from(height) / scale) as u32,
            isolated,
        });
    }
    let left = x * last / span;
    let right = left + 1;
    let a = i128::from(values[left]?.max(0));
    let b = i128::from((*values.get(right)?)?.max(0));
    let frac = (x * last % span) as i128;
    let value = a * (span as i128 - frac) + b * frac;
    Some(Dot {
        height: (value * i128::from(height) / (scale * span as i128)) as u32,
        isolated: false,
    })
}

fn bits(dot: Option<Dot>, row: u32, masks: [u8; 4]) -> u8 {
    let Some(dot) = dot else { return 0 };
    let mut bits = 0;
    for (offset, mask) in masks.into_iter().enumerate() {
        let h = row * 4 + offset as u32;
        if h == dot.height || (h < dot.height && !dot.isolated) {
            bits |= mask;
        }
    }
    bits
}

fn area(buffer: &mut Buffer, plot: Rect, values: &[Option<i64>], scale: i128) {
    let span = usize::from(plot.width) * 2 - 1;
    let height = u32::from(plot.height) * 4 - 1;
    for x in 0..plot.width {
        let left = column(values, usize::from(x) * 2, span, scale, height);
        let right = column(values, usize::from(x) * 2 + 1, span, scale, height);
        let Some(upper) = [left, right].into_iter().flatten().map(|d| d.height / 4).max() else {
            continue;
        };
        for row in 0..=upper {
            let mask = bits(left, row, [64, 4, 2, 1]) | bits(right, row, [128, 32, 16, 8]);
            if mask == 0 {
                continue;
            }
            let color = if row == upper {
                theme::CYAN
            } else {
                theme::gradient(row as f32 / upper as f32)
            };
            let glyph = char::from_u32(0x2800 + u32::from(mask)).unwrap_or('·');
            buffer[(plot.x + x, plot.bottom() - 1 - row as u16)]
                .set_char(glyph)
                .set_fg(color);
        }
    }
}

/// Round the scale up to three equal, readable intervals. i128 leaves room
/// for labels and sub-cell interpolation even for an i64::MAX measurement.
fn scale(peak: i64) -> i128 {
    let peak = i128::from(peak.max(1));
    let mut step = 1;
    while peak > step * 12 {
        step *= 10;
    }
    let interval = 3 * step;
    ((peak + interval - 1) / interval) * interval
}

fn tick(mut value: i128) -> String {
    if value < 1000 {
        return value.to_string();
    }
    for suffix in ["k", "M", "G", "T", "P", "E"] {
        if value < 1_000_000 {
            let fraction = value / 100 % 10;
            let whole = value / 1000;
            return if fraction == 0 {
                format!("{whole}{suffix}")
            } else {
                format!("{whole}.{fraction}{suffix}")
            };
        }
        value /= 1000;
    }
    "—".into()
}

fn axes(buffer: &mut Buffer, plot: Rect, samples: &Samples, scale: i128) {
    let count = samples.values().len();
    let span = usize::from(plot.width) - 1;
    let axis = theme::colored(theme::BORDER);
    let rule = "┄".repeat(usize::from(plot.width));
    for i in 0..=3 {
        let y = plot.bottom() - 1 - ((u32::from(plot.height) - 1) * i / 3) as u16;
        let label = tick(scale * i128::from(i) / 3);
        widgets::put(buffer, plot.x - 1 - label.len() as u16, y, &label, theme::muted(), 5);
        widgets::put(buffer, plot.x, y, &rule, axis, plot.width);
    }
    widgets::put(
        buffer,
        plot.x,
        plot.bottom(),
        &"─".repeat(usize::from(plot.width)),
        axis,
        plot.width,
    );
    let last = samples.first + (count - 1) as u32;
    let label_width = format!("{last:02}").len();
    let step = [1, 2, 4, 8, 12, 16, 24, 30, 60]
        .into_iter()
        .find(|&step| step * span >= (label_width + 7) * (count - 1))
        .unwrap_or(60);
    let mut next = 0;
    for i in 0..count {
        let round = samples.first + i as u32;
        let col = position(i, count, span);
        let label = format!("{round:02}");
        let x = col.saturating_sub(label.len() / 2).min(span + 1 - label.len());
        if i > 0
            && i + 1 < count
            && (!(round as usize).is_multiple_of(step) || x < next || x + label.len() + 2 > span + 1 - label_width)
        {
            continue;
        }
        widgets::put(buffer, plot.x + col as u16, plot.bottom(), "┬", axis, 1);
        widgets::put(
            buffer,
            plot.x + x as u16,
            plot.bottom() + 1,
            &label,
            theme::muted(),
            label.len() as u16,
        );
        next = x + label.len() + 2;
    }
}

pub(super) fn paint(buffer: &mut Buffer, outer: Rect, samples: &Samples) {
    let plot = Rect::new(outer.x + 7, outer.y + 1, outer.width - 9, outer.height - 3);
    let values = samples.values();
    let Some((peak_index, peak)) = values
        .iter()
        .enumerate()
        .filter_map(|(i, v)| v.map(|v| (i, v)))
        .max_by_key(|(_, v)| *v)
    else {
        widgets::put_line_centered(
            buffer,
            outer,
            outer.y + outer.height / 2,
            &ratatui::text::Line::styled("No samples in this window", theme::muted()),
        );
        return;
    };
    let scale = scale(peak);
    axes(buffer, plot, samples, scale);
    area(buffer, plot, values, scale);
    let mut peak_end = 0;
    if peak_index + 1 != values.len() && values.iter().flatten().count() > 1 {
        let mut label = format!("▼ {}", number(peak));
        let width = crate::text::display_width(&label) as u16;
        let column = position(peak_index, values.len(), usize::from(plot.width) * 2 - 1) as u16 / 2;
        let mut x = plot.x + column;
        if column + width > plot.width {
            if column + 1 >= width {
                label = format!("{} ▼", number(peak));
                x -= width - 1;
            } else {
                label = "▼".into();
            }
        }
        peak_end = widgets::put(buffer, x, outer.y, &label, theme::bold(theme::WARNING), width);
    }
    if let Some(Some(last)) = values.last() {
        let y = plot.bottom()
            - 1
            - (i128::from((*last).max(0)) * i128::from(u32::from(plot.height) * 4 - 1) / scale / 4) as u16;
        widgets::put(buffer, plot.right() - 1, y, "●", theme::bold(theme::CYAN), 1);
        let label = number(*last);
        let width = crate::text::display_width(&label) as u16;
        if y > plot.y || plot.right() - width > peak_end {
            widgets::put(
                buffer,
                plot.right() - width,
                y - 1,
                &label,
                theme::bold(theme::CYAN),
                width,
            );
        }
    }
}

/// Only cache the foreground. The row background follows focus and hover.
pub(super) type Spark = Vec<(u16, char, Color)>;

/// Downsampling keeps bucket maxima, but a missing round leaves a break
/// rather than a bar connecting two runs.
pub(super) fn spark(width: u16, samples: &Samples) -> Spark {
    const BLOCKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let values = samples.values();
    let width = usize::from(width).min(values.len());
    let mut points = Vec::with_capacity(width);
    let peak = values.iter().flatten().copied().max().unwrap_or_default().max(1);
    let single = values.iter().flatten().count() == 1;
    for i in 0..width {
        let bucket = &values[i * values.len() / width..(i + 1) * values.len() / width];
        let Some(value) = bucket.iter().flatten().max() else {
            continue;
        };
        let h = (i128::from((*value).max(0)) * 7 / i128::from(peak)) as usize;
        let color = theme::mix(theme::CYAN, theme::PRIMARY, h as f32 / 7.0);
        let glyph = if single || bucket.contains(&None) {
            '●'
        } else {
            BLOCKS[h]
        };
        points.push((i as u16, glyph, color));
    }
    points
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monitoring_dots_interpolate_only_between_adjacent_measurements() {
        let values = [Some(0), None, Some(4), Some(12)];
        assert_eq!(column(&values, 0, 90, 12, 120).unwrap().height, 0);
        for x in 1..60 {
            assert!(column(&values, x, 90, 12, 120).is_none());
        }
        assert_eq!(column(&values, 75, 90, 12, 120).unwrap().height, 80);
        let lonely = [Some(i64::MAX)];
        let max = scale(i64::MAX);
        assert!(column(&lonely, 0, 90, max, 120).is_none());
        let point = column(&lonely, 90, 90, max, 120).unwrap();
        assert!(point.isolated && point.height <= 120);
        assert_eq!(bits(Some(point), 0, [64, 4, 2, 1]), 0);
    }

    #[test]
    fn monitoring_axis_preserves_fractional_units() {
        assert_eq!(tick(scale(1100)), "1.2k");
        assert_eq!(tick(scale(1_100_000)), "1.2M");
        assert_eq!(tick(scale(8640)), "9k");
    }
}
