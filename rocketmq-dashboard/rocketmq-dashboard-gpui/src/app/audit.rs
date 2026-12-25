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

//! Application-level audit persistence feedback survives feature replacement and sign out.

use gpui::{
    Context, InteractiveElement as _, IntoElement, ParentElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _,
};
use gpui_component::Sizable as _;

use super::{ReadyScreen, RocketmqDashboard, StartupState};
use crate::{
    components::{
        focus_button::focus_button,
        states::{self, NoticeTone},
        toast::ToastHost,
    },
    i18n::tr,
    route::AppRoute,
};

impl RocketmqDashboard {
    pub(super) fn subscribe_audit(&mut self, cx: &mut Context<Self>) {
        let Some(mut changes) = self.services.audit_changes() else {
            return;
        };
        self.audit_task = Some(cx.spawn(async move |this, cx| {
            while changes.changed().await.is_ok() {
                if this.update(cx, |_, cx| cx.notify()).is_err() {
                    break;
                }
            }
        }));
    }

    /// Repeats only the local audit write. No command is kept or sent again.
    fn retry_audit_writes(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.audit_retry_task.is_some() {
            return;
        }
        let services = self.services.clone();
        self.audit_retry_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.retry_audit_writes().await;
            let _ = this.update_in(cx, |this, window, cx| {
                this.audit_retry_task = None;
                if result.is_err() || this.services.audit_write_warning() {
                    ToastHost::error("The audit record still could not be saved", window, cx);
                } else {
                    ToastHost::success("Audit record saved. No operation was repeated.", window, cx);
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    pub(super) fn render_audit_warning(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let failed = self.services.audit_write_warning();
        let recovery = self.services.audit_recovery_warning();
        let signed_in = matches!(self.startup_state, StartupState::Ready(ReadyScreen::MainShell));
        let banner = |text: &'static str, cx: &mut Context<Self>| {
            states::notice(NoticeTone::Warning, tr(text), cx)
                .rounded_none()
                .border_x_0()
                .border_t_0()
        };
        // Both describe a finished or unconfirmed operation, so both stay until that changes.
        div()
            .id("audit-persistence-warning")
            .flex_shrink_0()
            .when(failed, |banners| {
                banners.child(
                    banner(
                        "An operation finished, but its audit record could not be saved. A retry only saves the record.",
                        cx,
                    )
                    .child(
                        div().debug_selector(|| "retry-audit-write".to_owned()).child(
                            focus_button("retry-audit-write")
                                .label(tr("Save the record again"))
                                .outline()
                                .small()
                                .loading(self.audit_retry_task.is_some())
                                .on_click(cx.listener(|this, _, window, cx| this.retry_audit_writes(window, cx))),
                        ),
                    ),
                )
            })
            .when(recovery, |banners| {
                banners.child(
                    banner(
                        "Some operations of an earlier run have no recorded result. Check their targets on the server before you change them again.",
                        cx,
                    )
                    .debug_selector(|| "audit-recovery-warning".to_owned())
                    .when(signed_in, |banner| {
                        banner.child(
                            div().debug_selector(|| "audit-show-unconfirmed".to_owned()).child(
                                focus_button("audit-show-unconfirmed")
                                    .label(tr("Show operations"))
                                    .outline()
                                    .small()
                                    .on_click(cx.listener(|this, _, window, cx| this.show_unconfirmed(window, cx))),
                            ),
                        )
                    }),
                )
            })
    }

    fn show_unconfirmed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.navigate(AppRoute::Audit, window, cx);
        // Unsaved settings can hold the navigation back.
        if self.history.current() == &AppRoute::Audit {
            self.legacy_pages
                .audit
                .update(cx, |view, cx| view.show_unconfirmed(window, cx));
        }
    }
}
