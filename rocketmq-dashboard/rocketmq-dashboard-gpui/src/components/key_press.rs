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

//! Keeps one key press from acting twice.
//!
//! GPUI clicks the focused button when Enter or Space is released, wherever the key was pressed. A
//! press that closes an overlay returns the focus to the button below it, so the release would click
//! that button. A release therefore counts only where its press was.

use gpui::{App, FocusHandle, Global, InteractiveElement, KeyUpEvent, Window};

#[derive(Default)]
struct PressedIn(Option<FocusHandle>);

impl Global for PressedIn {}

/// Remembers the focus at each press, before any key binding can move it.
pub(crate) fn init(cx: &mut App) {
    cx.set_global(PressedIn::default());
    cx.intercept_keystrokes(|_, window, cx| {
        let focused = window.focused(cx);
        cx.set_global(PressedIn(focused));
    })
    .detach();
}

/// The root element of a window needs this, so that it sees a release before its buttons do.
pub(crate) trait KeyPressGuard: InteractiveElement {
    fn guard_key_presses(self) -> Self {
        self.capture_key_up(|event: &KeyUpEvent, window: &mut Window, cx| {
            if matches!(event.keystroke.key.as_str(), "enter" | "space")
                && let Some(pressed) = cx.try_global::<PressedIn>()
                && pressed.0 != window.focused(cx)
            {
                window.prevent_default();
            }
        })
    }
}

impl<E: InteractiveElement> KeyPressGuard for E {}
