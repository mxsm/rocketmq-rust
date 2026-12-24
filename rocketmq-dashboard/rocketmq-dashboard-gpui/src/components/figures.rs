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
//! List panels: a toolbar, a scrolling body and a pager. The three kinds of paging differ in what
//! Key figures of a detail and the headings of its sections.

use gpui::{
    App, Div, FontWeight, IntoElement, ParentElement as _, SharedString, Styled as _, div, prelude::FluentBuilder as _,
    px,
};
use gpui_component::StyledExt as _;

use crate::{
    i18n::tr,
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// Writes a number with a separator between groups of three digits.
pub(crate) fn grouped(value: impl Into<i128>) -> String {
    let value = value.into();
    let digits = value.unsigned_abs().to_string();
    let mut text = String::with_capacity(digits.len() * 4 / 3 + 1);
    if value < 0 {
        text.push('-');
    }
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// Explains why a configuration without a version is read only.
pub(crate) const NO_VERSION: &str = "This Broker does not report a configuration version. Editing is not available, because it could undo a change of someone else.";

/// Configuration version of a Broker. Apache RocketMQ Brokers do not report one.
pub(crate) fn version(value: Option<u64>) -> String {
    value.map_or_else(|| tr("not reported").to_owned(), |value| value.to_string())
}

/// Writes a rate with two decimals and grouped digits.
pub(crate) fn rate(value: f64) -> String {
    let text = format!("{value:.2}");
    match text.split_once('.').map(|(whole, rest)| (whole.parse::<i128>(), rest)) {
        // The sign of "-0.25" is lost in its whole part.
        Some((Ok(whole), rest)) if whole != 0 || value >= 0. => format!("{}.{rest}", grouped(whole)),
        _ => text,
    }
}

pub(crate) struct Figure {
    label: SharedString,
    value: SharedString,
    detail: Option<SharedString>,
}

pub(crate) fn figure(label: impl Into<SharedString>, value: impl Into<SharedString>) -> Figure {
    Figure {
        label: label.into(),
        value: value.into(),
        detail: None,
    }
}

impl Figure {
    /// Quiet text after the value, such as a total or a unit.
    pub(crate) fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// Shows figures side by side. They wrap when their values need more room.
pub(crate) fn strip(figures: impl IntoIterator<Item = Figure>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .flex()
        .flex_wrap()
        .overflow_hidden()
        .rounded(metrics::CONTROL_RADIUS)
        .border_1()
        .border_color(palette.rule)
        .bg(palette.faint)
        .children(figures.into_iter().enumerate().map(|(index, figure)| {
            div()
                .flex_1()
                .min_w(px(120.))
                .px_4()
                .py_3()
                .when(index > 0, |cell| cell.border_l_1().border_color(palette.rule))
                .child(div().text_xs().text_color(palette.secondary_text).child(figure.label))
                .child(
                    div()
                        .mt_1()
                        .flex()
                        .flex_wrap()
                        .items_baseline()
                        .gap_1()
                        .child(
                            div()
                                .text_lg()
                                .numeric()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(palette.heading)
                                .child(figure.value),
                        )
                        .children(figure.detail.map(|detail| {
                            div()
                                .text_sm()
                                .numeric()
                                .text_color(palette.auxiliary_text)
                                .child(detail)
                        })),
                )
        }))
}

/// One fact with a short label. Use it where a full key and value table is too wide.
pub(crate) fn fact(label: impl Into<SharedString>, value: impl Into<SharedString>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .items_start()
        .gap_3()
        .text_sm()
        .child(
            div()
                .w(px(180.))
                .flex_none()
                .whitespace_normal()
                .text_color(palette.secondary_text)
                .child(label.into()),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .whitespace_normal()
                .text_color(palette.text)
                .child(value.into()),
        )
}

/// The heading of a section with an optional element at the right side.
pub(crate) fn section(title: impl Into<SharedString>, trailing: Option<impl IntoElement>, cx: &App) -> Div {
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_2()
        .child(
            div()
                .font_semibold()
                .text_color(cx.palette().heading)
                .child(title.into()),
        )
        .children(trailing)
}

#[cfg(test)]
mod tests {
    use super::{grouped, rate};

    #[test]
    fn a_rate_keeps_two_decimals_and_its_sign() {
        for (value, text) in [
            (0., "0.00"),
            (143.866, "143.87"),
            (12_486.5, "12,486.50"),
            (-0.25, "-0.25"),
        ] {
            assert_eq!(rate(value), text);
        }
    }

    #[test]
    fn digits_are_grouped_for_every_length_and_sign() {
        for (value, text) in [
            (0, "0"),
            (999, "999"),
            (1_000, "1,000"),
            (-12_345, "-12,345"),
            (4_827_102, "4,827,102"),
        ] {
            assert_eq!(grouped(value), text);
        }
        assert_eq!(grouped(i64::MIN), "-9,223,372,036,854,775,808");
    }
}
