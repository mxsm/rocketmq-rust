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
//!
//! | State                       | Screen                 | Ways out                                          |
//! |-----------------------------|------------------------|---------------------------------------------------|
//! | `Booting`                   | Loading                | The accepted startup result                       |
//! | `Failed`, retryable         | Failure with Retry     | Retry, configuration location, storage setup      |
//! | `Failed`, not retryable     | Failure without Retry  | Configuration location, storage setup, quit       |
//! | `Failed`, storage view open | Storage setup          | Completed setup restarts startup, Back            |
//! | `Ready(Login)`              | Sign in                | Sign in, disable authentication, security, quit   |
//! | `Ready(Login)`, recovery    | Security recovery      | Back to sign in, disabled authentication          |
//!
//! None of these screens mounts the navigation, the history or a protected page.

use gpui::{
    Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Styled as _, Window, div, img,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Sizable as _, StyledExt as _, button::ButtonVariants as _, scroll::ScrollableElement as _,
};

use super::{RocketmqDashboard, StartupState, shell::render_wordmark};
use crate::{
    assets::APP_MARK,
    components::{focus_button::focus_button, page_header, states},
    i18n::tr,
    theme::ActivePalette as _,
};

/// A centered card below the product name. It scrolls when the window is too low.
fn entry_card(card: impl IntoElement, window: &Window, cx: &Context<RocketmqDashboard>) -> Div {
    let palette = cx.palette();
    div().size_full().bg(palette.canvas).child(
        div().size_full().overflow_y_scrollbar().flex().flex_col().child(
            // A scroll area gives its content no height to fill, so the window supplies it.
            div()
                .w_full()
                .min_h(window.viewport_size().height)
                .px_4()
                .py(px(64.))
                .flex()
                .flex_col()
                .items_center()
                .justify_center()
                .gap_6()
                .child(
                    div()
                        .flex_shrink_0()
                        .flex()
                        .items_center()
                        .gap_3()
                        .child(img(APP_MARK).size(px(44.)).flex_shrink_0())
                        .child(render_wordmark(cx)),
                )
                .child(
                    div()
                        .debug_selector(|| "entry-card".to_owned())
                        .w(px(464.))
                        .max_w_full()
                        .min_w_0()
                        .flex_shrink_0()
                        .p_6()
                        .rounded_lg()
                        .border_1()
                        .border_color(palette.line)
                        .bg(palette.panel)
                        .text_color(palette.text)
                        .flex()
                        .flex_col()
                        .items_center()
                        .gap_5()
                        .child(card),
                ),
        ),
    )
}

impl RocketmqDashboard {
    pub(super) fn render_startup_loading(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        entry_card(states::loading_state(cx).p_0(), window, cx)
    }

    pub(super) fn render_startup_failure(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        if let Some(view) = &self.storage_setup_view {
            return div().size_full().child(view.clone());
        }
        let error = match &self.startup_state {
            StartupState::Failed(error) => error,
            StartupState::Booting | StartupState::Ready(_) => return self.render_startup_loading(window, cx),
        };
        let retryable = error.is_retryable();
        let detail = self.last_service_error.as_ref().unwrap_or(error).localized_summary();
        let failure = div()
            .w_full()
            .flex()
            .flex_col()
            .items_center()
            .gap_4()
            .child(states::error_state(
                tr("Dashboard startup needs attention"),
                detail,
                retryable.then(|| cx.listener(|this, _, window, cx| this.retry_startup(window, cx))),
                Some(cx.listener(|this, _, window, cx| this.open_config_location(window, cx))),
                cx,
            ))
            .when(!retryable, |failure| {
                failure.child(
                    div()
                        .debug_selector(|| "startup-not-retryable".to_owned())
                        .text_sm()
                        .text_center()
                        .text_color(cx.palette().secondary_text)
                        .child(tr(
                            "Retrying cannot resolve this problem. Correct the configuration or the storage, then start Dashboard again.",
                        )),
                )
            })
            .child(
                div()
                    .w_full()
                    .pt_4()
                    .border_t_1()
                    .border_color(cx.palette().rule)
                    .flex()
                    .flex_wrap()
                    .justify_center()
                    .gap_1()
                    .child(
                        focus_button("startup-storage-setup").small()
                            .debug_selector(|| "startup-storage-setup".into())
                            .label(tr("Storage setup"))
                            .ghost()
                            .on_click(cx.listener(|this, _, window, cx| this.open_storage_setup(window, cx))),
                    )
                    .when(!retryable, |actions| {
                        actions.child(
                            focus_button("startup-quit").small()
                                .debug_selector(|| "startup-quit".into())
                                .label(tr("Quit Dashboard"))
                                .ghost()
                                .on_click(|_, _, cx| cx.quit()),
                        )
                    }),
            );
        entry_card(failure, window, cx)
    }

    pub(super) fn render_login(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        let card = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_5()
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(
                        div()
                            .text_xl()
                            .font_semibold()
                            .text_color(cx.palette().heading)
                            .child(tr("Sign in")),
                    )
                    .child(
                        div()
                            .text_sm()
                            .text_color(cx.palette().secondary_text)
                            .child(tr("Use the configured local authentication service.")),
                    ),
            )
            .child(
                self.login
                    .render(cx.listener(|this, _, window, cx| this.submit_login(window, cx)), cx),
            )
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex_shrink_0()
                    .pt_4()
                    .border_t_1()
                    .border_color(cx.palette().rule)
                    .flex()
                    .flex_wrap()
                    .justify_center()
                    .gap_1()
                    .child(
                        focus_button("login-back")
                            .small()
                            .label(tr("Quit"))
                            .ghost()
                            .on_click(cx.listener(|_, _, window, _| window.remove_window())),
                    )
                    .child(
                        focus_button("login-security")
                            .small()
                            .debug_selector(|| "login-security".into())
                            .label(tr("Security settings"))
                            .ghost()
                            .on_click(cx.listener(|this, _, _, cx| this.open_login_security(cx))),
                    )
                    .child(
                        focus_button("login-disable-auth")
                            .small()
                            .debug_selector(|| "login-disable-auth".into())
                            .label(tr("Disable sign-in…"))
                            .ghost()
                            .disabled(self.login.is_submitting())
                            .on_click(cx.listener(|this, _, window, cx| this.request_disable_auth(window, cx))),
                    ),
            );
        entry_card(card, window, cx)
    }

    pub(super) fn render_login_security(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        div()
            .size_full()
            .bg(palette.canvas)
            .flex()
            .flex_col()
            .child(
                div()
                    .flex_shrink_0()
                    .pl_6()
                    // The language, theme and full-screen controls use the space on the right.
                    .pr(px(230.))
                    .py_3()
                    .flex()
                    .items_center()
                    .gap_4()
                    .bg(palette.panel)
                    .border_b_1()
                    .border_color(palette.line)
                    .child(
                        focus_button("security-back-to-login")
                            .debug_selector(|| "security-back-to-login".into())
                            .icon(gpui_component::IconName::ArrowLeft)
                            .label(tr("Back"))
                            .outline()
                            .flex_shrink_0()
                            .on_click(cx.listener(|this, _, window, cx| this.close_login_security(window, cx))),
                    )
                    .child(page_header::render(
                        "Security recovery",
                        "Review environment-backed authentication without entering the protected shell.",
                        None,
                        cx,
                    )),
            )
            .child(
                div()
                    .w_full()
                    .flex_1()
                    .min_h_0()
                    .pt_4()
                    .child(self.legacy_pages.ops.clone()),
            )
    }
}
