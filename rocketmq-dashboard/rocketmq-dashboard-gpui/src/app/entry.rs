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

//! Startup, storage recovery and sign-in screens shown before the main shell.

use gpui::{Context, InteractiveElement as _, ParentElement as _, Styled as _, div, px};
use gpui_component::{
    ActiveTheme as _, Disableable as _,
    button::{Button, ButtonVariants as _},
    scroll::ScrollableElement as _,
};

use super::{RocketmqDashboard, StartupState};
use crate::{
    components::{page_header, states},
    i18n::tr,
};

impl RocketmqDashboard {
    pub(super) fn render_startup_loading(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(theme.background)
            .child(states::loading_state(theme.foreground, theme.muted_foreground))
    }

    pub(super) fn render_startup_failure(&self, cx: &mut Context<Self>) -> gpui::Div {
        if let Some(view) = &self.storage_setup_view {
            return div().size_full().child(view.clone());
        }
        let theme = cx.theme();
        let error = match &self.startup_state {
            StartupState::Failed(error) => error,
            StartupState::Booting | StartupState::Ready(_) => return self.render_startup_loading(cx),
        };
        let retryable = error.is_retryable();
        let detail = self.last_service_error.as_ref().unwrap_or(error).localized_summary();

        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(theme.background)
            .flex_col()
            .gap_3()
            .child(states::error_state(
                tr("Dashboard startup needs attention"),
                detail,
                theme.foreground,
                theme.muted_foreground,
                retryable.then(|| cx.listener(|this, _, window, cx| this.retry_startup(window, cx))),
                Some(cx.listener(|this, _, window, cx| this.open_config_location(window, cx))),
            ))
            .child(
                Button::new("startup-storage-setup")
                    .debug_selector(|| "startup-storage-setup".into())
                    .label(tr("Storage setup"))
                    .on_click(cx.listener(|this, _, window, cx| this.open_storage_setup(window, cx))),
            )
    }

    pub(super) fn render_login(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div().size_full().bg(theme.background).child(
            div().size_full().overflow_y_scrollbar().child(
                div()
                    .w_full()
                    .min_h_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .p_4()
                    .child(
                        div()
                            .w(px(440.))
                            .max_w_full()
                            .min_w_0()
                            .h_auto()
                            .flex_shrink_0()
                            .text_color(theme.foreground)
                            .p_6()
                            .rounded(theme.radius_lg)
                            .bg(theme.popover)
                            .border_1()
                            .border_color(theme.border)
                            .flex()
                            .flex_col()
                            .gap_5()
                            .child(page_header::render(
                                "Sign in",
                                "Use the configured local authentication service.",
                                theme.foreground,
                                theme.muted_foreground,
                            ))
                            .child(self.login.render(
                                theme.danger,
                                cx.listener(|this, _, window, cx| this.submit_login(window, cx)),
                            ))
                            .child(
                                div()
                                    .w_full()
                                    .min_w_0()
                                    .flex_shrink_0()
                                    .flex()
                                    .flex_wrap()
                                    .gap_2()
                                    .child(
                                        Button::new("login-back")
                                            .label(tr("Back"))
                                            .ghost()
                                            .on_click(cx.listener(|_, _, window, _| window.remove_window())),
                                    )
                                    .child(
                                        Button::new("login-security")
                                            .label(tr("Security settings"))
                                            .ghost()
                                            .on_click(cx.listener(|this, _, _, cx| this.open_login_security(cx))),
                                    )
                                    .child(
                                        Button::new("login-disable-auth")
                                            .label(tr("Disable Auth"))
                                            .danger()
                                            .disabled(self.login.is_submitting())
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                this.disable_auth_from_login(window, cx);
                                            })),
                                    ),
                            ),
                    ),
            ),
        )
    }

    pub(super) fn render_login_security(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div()
            .size_full()
            .bg(theme.background)
            .flex()
            .flex_col()
            .child(
                div()
                    .px_6()
                    .py_4()
                    .flex()
                    .items_center()
                    .gap_3()
                    .border_b_1()
                    .border_color(theme.border)
                    .child(
                        Button::new("security-back-to-login")
                            .label(tr("Back"))
                            .ghost()
                            .on_click(cx.listener(|this, _, _, cx| this.close_login_security(cx))),
                    )
                    .child(page_header::render(
                        "Security recovery",
                        "Review environment-backed authentication without entering the protected shell.",
                        theme.foreground,
                        theme.muted_foreground,
                    )),
            )
            .child(div().flex_1().min_h_0().child(self.legacy_pages.ops.clone()))
    }
}
