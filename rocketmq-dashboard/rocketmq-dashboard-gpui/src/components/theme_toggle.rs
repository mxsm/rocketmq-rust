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

//! The light and dark theme button shared by every screen.

use gpui::{App, InteractiveElement as _};
use gpui_component::{
    ActiveTheme as _, IconName,
    button::{Button, ButtonVariants as _},
};

use crate::{
    components::focus_button::focus_button,
    i18n::{LiveTooltip as _, tr},
    theme,
};

pub(crate) fn render(cx: &App) -> Button {
    focus_button("toggle-theme")
        .debug_selector(|| "toggle-theme".to_owned())
        .icon(if cx.theme().mode.is_dark() {
            IconName::Sun
        } else {
            IconName::Moon
        })
        .ghost()
        // The tooltip stays open during a click, so it reads the theme each time it is drawn.
        .live_tooltip(|cx| tr(hint(cx)))
        .on_click(|_, window, cx| theme::toggle(window, cx))
}

fn hint(cx: &App) -> &'static str {
    if cx.theme().mode.is_dark() {
        "Switch to light theme"
    } else {
        "Switch to dark theme"
    }
}
