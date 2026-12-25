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
//! Line chart of real observations on one time axis and one value axis.
//!
//! A missing sample leaves a gap. The chart never fills it with zero or a line.

use std::{cell::Cell, rc::Rc};

use gpui::{
    App, Bounds, Div, Hsla, ParentElement as _, PathBuilder, Pixels, SharedString, Styled as _, canvas, div, fill,
    point, prelude::FluentBuilder as _, px, relative, size,
};

use crate::{
    components::figures::grouped,
    theme::{ActivePalette as _, NumericText as _},
};

const PLOT_HEIGHT: Pixels = px(220.);
const VALUE_INTERVALS: u8 = 4;
/// Distances of the time labels in seconds. The first one with few enough labels is used.
const TIME_STEPS: [u64; 8] = [60, 300, 600, 1_800, 3_600, 10_800, 14_400, 21_600];
const MAX_TIME_LABELS: u64 = 7;

/// Where the plot was drawn last. It turns a pointer position into a time.
pub(crate) type PlotArea = Rc<Cell<Bounds<Pixels>>>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Sample {
    pub(crate) epoch_ms: u64,
    pub(crate) value: f64,
}

pub(crate) struct Series {
    pub(crate) color: Hsla,
    /// In the order of time.
    pub(crate) samples: Vec<Sample>,
}

pub(crate) struct Chart {
    pub(crate) series: Vec<Series>,
    pub(crate) start_ms: u64,
    pub(crate) end_ms: u64,
    /// Samples that are further apart are not connected.
    pub(crate) max_gap_ms: u64,
    /// Starts the value axis at zero. Without it, the axis starts near the smallest value.
    pub(crate) from_zero: bool,
    /// The values are counts, so the axis has no fractions.
    pub(crate) whole: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct ChartPoint {
    x: f32,
    y: f32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct ValueAxis {
    low: f64,
    step: f64,
}

impl ValueAxis {
    fn new(min: f64, max: f64, from_zero: bool, whole: bool) -> Self {
        let min = if from_zero { min.min(0.) } else { min };
        let mut step = nice_step((max - min) / f64::from(VALUE_INTERVALS), whole);
        loop {
            let low = (min / step).floor() * step;
            // The second part stops at values that a larger step cannot change.
            if low + step * f64::from(VALUE_INTERVALS) >= max || !step.is_finite() {
                return Self { low, step };
            }
            step = nice_step(step * 1.01, whole);
        }
    }

    fn high(self) -> f64 {
        self.low + self.step * f64::from(VALUE_INTERVALS)
    }

    fn label(self, index: u8) -> String {
        let value = self.low + self.step * f64::from(index);
        if self.step >= 1. && self.step.fract() == 0. {
            return grouped(value.round() as i64);
        }
        let digits = (1. - self.step.log10().floor()).clamp(1., 6.) as usize;
        format!("{value:.digits$}")
    }
}

/// The smallest of 1, 2, 2.5 and 5 times a power of ten that is not below `raw`.
fn nice_step(raw: f64, whole: bool) -> f64 {
    if raw <= 0. {
        return 1.;
    }
    let magnitude = 10_f64.powf(raw.log10().floor());
    let step = [1., 2., 2.5, 5., 10.]
        .into_iter()
        .map(|factor| factor * magnitude)
        .find(|step| *step >= raw)
        .unwrap_or(10. * magnitude);
    if whole { step.max(1.).ceil() } else { step }
}

/// All times with a sample in at least one series.
pub(crate) fn sample_times<'a>(series: impl IntoIterator<Item = &'a Series>) -> Vec<u64> {
    let mut times = series
        .into_iter()
        .flat_map(|series| series.samples.iter().map(|sample| sample.epoch_ms))
        .collect::<Vec<_>>();
    times.sort_unstable();
    times.dedup();
    times
}

impl Chart {
    /// The time with a sample that is next to the pointer.
    pub(crate) fn nearest_time(
        times: &[u64],
        start_ms: u64,
        end_ms: u64,
        area: Bounds<Pixels>,
        x: Pixels,
    ) -> Option<u64> {
        let share = ((x - area.left()) / area.size.width.max(px(1.))).clamp(0., 1.);
        let time = start_ms + (f64::from(share) * end_ms.saturating_sub(start_ms) as f64) as u64;
        times.iter().copied().min_by_key(|sample| sample.abs_diff(time))
    }

    /// `marked` is the time that the values above the chart belong to.
    pub(crate) fn render(self, marked: Option<u64>, area: PlotArea, cx: &App) -> Div {
        let palette = cx.palette();
        let (min, max) = value_bounds(&self.series);
        let axis = ValueAxis::new(min, max, self.from_zero, self.whole);
        let (start, end) = (self.start_ms, self.end_ms);
        let label = |text: SharedString| {
            div()
                .absolute()
                .text_xs()
                .line_height(px(16.))
                .whitespace_nowrap()
                .text_color(palette.auxiliary_text)
                .child(text)
        };
        let values = (0..=VALUE_INTERVALS).map(|index| {
            let share = 1. - f32::from(index) / f32::from(VALUE_INTERVALS);
            label(axis.label(index).into())
                .numeric()
                .right(px(8.))
                .top(PLOT_HEIGHT * share - px(8.))
        });
        let times = time_labels(start, end).into_iter().map(|(share, text)| {
            label(text.into())
                .numeric()
                .top(px(6.))
                .left(relative(share))
                .w(px(48.))
                .ml(px(-24.))
                .text_center()
        });
        let (grid, base, surface) = (palette.line, palette.strong_line, palette.panel);
        let gap = self.max_gap_ms;
        let series = self.series;
        let plot = canvas(
            move |bounds, _, _| {
                area.set(bounds);
                let width = f32::from(bounds.size.width).max(1.);
                let height = f32::from(bounds.size.height).max(1.);
                let project = Projection {
                    start,
                    end,
                    axis,
                    width,
                    height,
                };
                series
                    .into_iter()
                    .map(|series| {
                        let marked = marked.and_then(|time| {
                            series
                                .samples
                                .iter()
                                .find(|sample| sample.epoch_ms == time)
                                .map(|sample| project.point(*sample))
                        });
                        let segments = project_chart_segments(&series.samples, gap, &project);
                        (series.color, segments, marked)
                    })
                    .collect::<Vec<_>>()
            },
            move |bounds, series, window, _| {
                for index in 0..=VALUE_INTERVALS {
                    let y = bounds.size.height * (f32::from(index) / f32::from(VALUE_INTERVALS));
                    let color = if index == VALUE_INTERVALS { base } else { grid };
                    window.paint_quad(fill(
                        Bounds::new(bounds.origin + point(px(0.), y), size(bounds.size.width, px(1.))),
                        color,
                    ));
                }
                let at = |projected: ChartPoint| bounds.origin + point(px(projected.x), px(projected.y));
                for (color, segments, _) in &series {
                    for segment in segments {
                        let (Some(first), Some(last)) = (segment.first(), segment.last()) else {
                            continue;
                        };
                        if segment.len() == 1 {
                            window.paint_quad(dot(at(*first), px(2.), *color));
                            continue;
                        }
                        let mut surface = PathBuilder::fill();
                        surface.move_to(point(at(*first).x, bounds.bottom()));
                        for projected in segment {
                            surface.line_to(at(*projected));
                        }
                        surface.line_to(point(at(*last).x, bounds.bottom()));
                        surface.close();
                        if let Ok(path) = surface.build() {
                            window.paint_path(path, color.opacity(0.08));
                        }
                        let mut line = PathBuilder::stroke(px(1.5));
                        line.move_to(at(*first));
                        for projected in &segment[1..] {
                            line.line_to(at(*projected));
                        }
                        if let Ok(path) = line.build() {
                            window.paint_path(path, *color);
                        }
                    }
                }
                if let Some(x) = series.iter().find_map(|(_, _, marked)| marked.map(|marked| marked.x)) {
                    window.paint_quad(fill(
                        Bounds::new(bounds.origin + point(px(x), px(0.)), size(px(1.), bounds.size.height)),
                        base,
                    ));
                }
                for (color, _, marked) in &series {
                    if let Some(marked) = marked {
                        window.paint_quad(dot(at(*marked), px(5.), surface));
                        window.paint_quad(dot(at(*marked), px(4.), *color));
                    }
                }
            },
        )
        .size_full();
        div()
            .w_full()
            .min_w_0()
            .pt_2()
            .pr(px(24.))
            .flex()
            .child(div().relative().w(px(76.)).flex_none().children(values))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(div().w_full().h(PLOT_HEIGHT).child(plot))
                    .child(div().relative().w_full().h(px(24.)).children(times)),
            )
            .when(start >= end, |chart| chart.invisible())
    }
}

fn dot(center: gpui::Point<Pixels>, radius: Pixels, color: Hsla) -> gpui::PaintQuad {
    let mut dot = fill(
        Bounds::new(center - point(radius, radius), size(radius * 2., radius * 2.)),
        color,
    );
    dot.corner_radii = gpui::Corners::all(radius);
    dot
}

fn time_labels(start_ms: u64, end_ms: u64) -> Vec<(f32, String)> {
    let span = end_ms.saturating_sub(start_ms).max(1);
    let step = TIME_STEPS
        .into_iter()
        .map(|seconds| seconds * 1_000)
        .find(|step| span / step < MAX_TIME_LABELS)
        .unwrap_or(TIME_STEPS[TIME_STEPS.len() - 1] * 1_000);
    (start_ms.div_ceil(step)..=end_ms / step)
        .filter_map(|index| {
            let time = index * step;
            let text = chrono::DateTime::from_timestamp_millis(i64::try_from(time).ok()?)?;
            let share = (time - start_ms) as f64 / span as f64;
            Some((share as f32, text.format("%H:%M").to_string()))
        })
        .collect()
}

fn value_bounds(series: &[Series]) -> (f64, f64) {
    let (min, max) = series
        .iter()
        .flat_map(|series| &series.samples)
        .map(|sample| sample.value)
        .filter(|value| value.is_finite())
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(min, max), value| {
            (min.min(value), max.max(value))
        });
    if min <= max { (min, max) } else { (0., 0.) }
}

struct Projection {
    start: u64,
    end: u64,
    axis: ValueAxis,
    width: f32,
    height: f32,
}

impl Projection {
    fn point(&self, sample: Sample) -> ChartPoint {
        let time_span = self.end.saturating_sub(self.start).max(1) as f64;
        let x = sample.epoch_ms.saturating_sub(self.start) as f64 / time_span;
        let y = (sample.value - self.axis.low) / (self.axis.high() - self.axis.low);
        ChartPoint {
            x: (x * f64::from(self.width)) as f32,
            y: ((1. - y) * f64::from(self.height)) as f32,
        }
    }
}

fn project_chart_segments(samples: &[Sample], max_gap_ms: u64, project: &Projection) -> Vec<Vec<ChartPoint>> {
    let mut segments: Vec<Vec<ChartPoint>> = Vec::new();
    let mut previous = None;
    for sample in samples.iter().filter(|sample| sample.value.is_finite()) {
        let connected = previous.is_some_and(|previous| sample.epoch_ms.saturating_sub(previous) <= max_gap_ms);
        previous = Some(sample.epoch_ms);
        let projected = project.point(*sample);
        match segments.last_mut() {
            Some(segment) if connected => segment.push(projected),
            _ => segments.push(vec![projected]),
        }
    }
    segments
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples(points: &[(u64, f64)]) -> Vec<Sample> {
        points
            .iter()
            .map(|(epoch_ms, value)| Sample {
                epoch_ms: *epoch_ms,
                value: *value,
            })
            .collect()
    }

    fn series(points: &[(u64, f64)]) -> Series {
        Series {
            color: Hsla::default(),
            samples: samples(points),
        }
    }

    #[test]
    fn chart_projects_real_coordinates_and_keeps_gap_segments_separate() {
        let project = Projection {
            start: 0,
            end: 600,
            axis: ValueAxis::new(10., 20., true, false),
            width: 300.,
            height: 100.,
        };
        let projected = project_chart_segments(&samples(&[(0, 10.), (60, 20.), (600, 0.)]), 120, &project);
        assert_eq!(projected.len(), 2, "a gap is not connected and not filled");
        assert_eq!(
            projected[0],
            [ChartPoint { x: 0., y: 50. }, ChartPoint { x: 30., y: 0. }]
        );
        assert_eq!(projected[1], [ChartPoint { x: 300., y: 100. }]);
    }

    #[test]
    fn the_value_axis_contains_all_values_and_labels_round_steps() {
        for (min, max, from_zero, whole, labels) in [
            (0., 0., true, false, ["0", "1", "2", "3", "4"]),
            (1., 3., true, true, ["0", "1", "2", "3", "4"]),
            (0., 13_800., true, false, ["0", "5,000", "10,000", "15,000", "20,000"]),
            (0., 0.5, true, false, ["0.00", "0.20", "0.40", "0.60", "0.80"]),
            (
                319_010.,
                323_426.,
                false,
                true,
                ["318,000", "320,000", "322,000", "324,000", "326,000"],
            ),
        ] {
            let axis = ValueAxis::new(min, max, from_zero, whole);
            assert!(axis.low <= min && axis.high() >= max);
            assert_eq!([0, 1, 2, 3, 4].map(|index| axis.label(index)), labels);
        }
        // An extreme sample must not hang the page.
        ValueAxis::new(0., f64::MAX, true, false);
    }

    #[test]
    fn time_labels_are_at_round_minutes_inside_the_window() {
        let start = 13 * 3_600_000 + 30 * 60_000 + 8_000;
        let labels = time_labels(start, start + 3_600_000);
        let texts = labels.iter().map(|(_, text)| text.as_str()).collect::<Vec<_>>();
        assert_eq!(texts, ["13:40", "13:50", "14:00", "14:10", "14:20", "14:30"]);
        assert!(labels.iter().all(|(share, _)| (0. ..=1.).contains(share)));
        assert_eq!(time_labels(0, 86_400_000 - 1).len(), 6);
    }

    #[test]
    fn the_pointer_finds_the_nearest_time_of_any_series() {
        let times = sample_times(&[series(&[(100, 1.), (300, 1.)]), series(&[(200, 1.), (300, 2.)])]);
        assert_eq!(times, [100, 200, 300]);
        let area = Bounds::new(point(px(50.), px(0.)), size(px(400.), px(100.)));
        let at = |x| Chart::nearest_time(&times, 0, 400, area, px(x));
        assert_eq!(at(0.), Some(100));
        assert_eq!(at(240.), Some(200));
        assert_eq!(at(900.), Some(300));
        assert_eq!(Chart::nearest_time(&[], 0, 400, area, px(60.)), None);
    }
}
