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

//! Notification helpers backed by the root-owned `gpui-component` queue.

use gpui::{InteractiveElement as _, IntoElement as _, ParentElement as _, Styled as _, Window, div};
use gpui_component::{
    WindowExt as _,
    notification::{Notification, NotificationType},
};

use crate::i18n::Message;

/// Thin dashboard façade over the root-owned official notification queue.
pub struct ToastHost;

impl ToastHost {
    /// Pushes a successful operation summary through the root-owned notification host.
    pub fn success(summary: impl Into<Message>, window: &mut Window, cx: &mut gpui::App) {
        Self::show(NotificationType::Success, summary.into(), window, cx);
    }

    /// Pushes a safe error summary through the root-owned notification host.
    pub fn error(summary: impl Into<Message>, window: &mut Window, cx: &mut gpui::App) {
        Self::show(NotificationType::Error, summary.into(), window, cx);
    }

    fn show(kind: NotificationType, summary: Message, window: &mut Window, cx: &mut gpui::App) {
        let notification = Notification::new().with_type(kind).content(move |_, _, _| {
            div()
                .debug_selector(|| "toast-message".to_owned())
                .text_sm()
                .child(summary.to_string())
                .into_any_element()
        });
        window.push_notification(notification, cx);
    }
}
