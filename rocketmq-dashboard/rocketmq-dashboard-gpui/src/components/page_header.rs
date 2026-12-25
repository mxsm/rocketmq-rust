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

//! Reusable page heading composition.

use crate::{
    i18n::tr,
    theme::{ActivePalette as _, metrics},
};
use gpui::{App, Div, InteractiveElement as _, ParentElement as _, Styled as _, div};
use gpui_component::StyledExt as _;

/// Renders a page title with a short scoped description.
///
/// `actions` are in the row of the title. They move below it when the window is too narrow.
pub fn render(title: &'static str, description: &'static str, actions: Option<Div>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_1()
        .child(
            div()
                .w_full()
                .flex()
                .flex_wrap()
                .items_center()
                .justify_between()
                .gap_2()
                .child(
                    div()
                        .text_size(metrics::PAGE_TITLE)
                        .font_semibold()
                        .text_color(palette.heading)
                        .child(tr(title)),
                )
                .children(actions),
        )
        .child(
            div()
                .debug_selector(|| "page-description".to_owned())
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_sm()
                .text_color(palette.secondary_text)
                .child(tr(description)),
        )
}
