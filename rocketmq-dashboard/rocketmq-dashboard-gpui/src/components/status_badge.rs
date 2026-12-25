// Copyright 2025 The RocketMQ Rust Authors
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

//! Compact status label.

use gpui::{App, Div, Hsla, ParentElement as _, SharedString, Styled as _, div, px};
use gpui_component::StyledExt as _;

use crate::theme::{ActivePalette as _, NumericText as _};

/// Meaning of a status label. Text always repeats the meaning, so color is never the only sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BadgeTone {
    /// Neutral facts and unknown values.
    Neutral,
    /// The active choice.
    Accent,
    Info,
    Success,
    Warning,
    Danger,
}

impl BadgeTone {
    /// Background and text color.
    pub(crate) fn colors(self, cx: &App) -> (Hsla, Hsla) {
        let palette = cx.palette();
        match self {
            Self::Neutral => (palette.neutral, palette.secondary_text),
            Self::Accent => (palette.primary.surface, palette.accent),
            Self::Info => (palette.info.surface, palette.info.base),
            Self::Success => (palette.success.surface, palette.success.base),
            Self::Warning => (palette.warning.surface, palette.warning.base),
            Self::Danger => (palette.danger.surface, palette.danger.base),
        }
    }
}

pub(crate) fn render(label: &str, tone: BadgeTone, cx: &App) -> Div {
    let (background, foreground) = tone.colors(cx);
    div()
        .px_2()
        .py(px(2.))
        .flex_shrink_0()
        .whitespace_nowrap()
        .rounded(px(5.))
        .text_xs()
        .font_medium()
        .bg(background)
        .text_color(foreground)
        .child(label.to_owned())
}

/// A status inside a table row: a colored dot in front of its text.
pub(crate) fn dot(label: impl Into<SharedString>, tone: BadgeTone, cx: &App) -> Div {
    let color = match tone {
        BadgeTone::Neutral => cx.palette().auxiliary_text,
        _ => tone.colors(cx).1,
    };
    div()
        .min_w_0()
        .flex()
        .items_center()
        .gap_2()
        .text_sm()
        .child(div().size(px(6.)).flex_none().rounded_full().bg(color))
        .child(div().min_w_0().one_line().text_color(color).child(label.into()))
}
