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
    Context, InteractiveElement as _, IntoElement, ParentElement as _, Styled as _, div, prelude::FluentBuilder as _,
};
use gpui_component::{Sizable as _, button::Button};

use super::RocketmqDashboard;
use crate::{
    components::states::{self, NoticeTone},
    i18n::tr,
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

    pub(super) fn render_audit_warning(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let failed = self.services.audit_write_warning();
        let recovery = self.services.audit_recovery_warning();
        // Both lines describe a finished or unconfirmed operation. The only action repeats the local
        // audit write, never the operation.
        div()
            .id("audit-persistence-warning")
            .flex_shrink_0()
            .when(failed || recovery, |banner| {
                banner.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr(if failed {
                            "The operation result is preserved, but its local audit write failed. Retrying the audit will only save that result."
                        } else {
                            "Some earlier desktop operations have no confirmed outcome. Verify their server state before submitting another change."
                        }),
                        cx,
                    )
                    .rounded_none()
                    .border_x_0()
                    .border_t_0()
                    .when(failed, |banner| {
                        banner.child(
                            div().debug_selector(|| "retry-audit-write".to_owned()).child(
                                Button::new("retry-audit-write")
                                    .label(tr("Retry audit write"))
                                    .outline()
                                    .small()
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        let services = this.services.clone();
                                        this.audit_retry_task = Some(cx.spawn(async move |_, _| {
                                            let _ = services.retry_audit_writes().await;
                                        }));
                                    })),
                            ),
                        )
                    }),
                )
            })
    }
}
