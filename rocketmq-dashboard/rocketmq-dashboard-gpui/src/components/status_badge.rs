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

use gpui::{App, Div, ParentElement as _, Styled as _, div, px};
use gpui_component::StyledExt as _;

use crate::theme::ActivePalette as _;

/// Meaning of a status label. Text always repeats the meaning, so color is never the only sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BadgeTone {
    /// Neutral facts and unknown values.
    Neutral,
    /// The active choice.
    Accent,
    Success,
    Danger,
}

pub(crate) fn render(label: &str, tone: BadgeTone, cx: &App) -> Div {
    let palette = cx.palette();
    let (background, foreground) = match tone {
        BadgeTone::Neutral => (palette.neutral, palette.secondary_text),
        BadgeTone::Accent => (palette.primary.surface, palette.accent),
        BadgeTone::Success => (palette.success.surface, palette.success.base),
        BadgeTone::Danger => (palette.danger.surface, palette.danger.base),
    };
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
