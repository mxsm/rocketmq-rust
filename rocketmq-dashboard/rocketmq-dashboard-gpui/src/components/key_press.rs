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

//! Rules for key presses that GPUI and the component library leave open.
//!
//! GPUI clicks the focused button when Enter or Space is released, wherever the key was pressed. A
//! press that closes an overlay returns the focus to the button below it, so the release would click
//! that button. A release therefore counts only where its press was.
//!
//! Tab has to enter a window whose focus is missing or on a control that is gone, and it has to stay in an open dialog or Sheet. Behind
//! the overlay, the focus would be on a covered control and Escape would no longer close the overlay.

use gpui::{App, Div, FocusHandle, Global, InteractiveElement, KeyUpEvent, Window, div};
use gpui_component::WindowExt as _;

/// More than the controls of any page.
const MAX_STEPS: usize = 500;

struct KeyPresses {
    pressed_in: Option<FocusHandle>,
    dialogs: FocusHandle,
    sheets: FocusHandle,
}

impl Global for KeyPresses {}

pub(crate) fn init(cx: &mut App) {
    let presses = KeyPresses {
        pressed_in: None,
        dialogs: cx.focus_handle(),
        sheets: cx.focus_handle(),
    };
    cx.set_global(presses);
    // An interceptor sees each press before any key binding can move the focus.
    cx.intercept_keystrokes(|event, window, cx| {
        cx.global_mut::<KeyPresses>().pressed_in = window.focused(cx);
        let modifiers = event.keystroke.modifiers;
        if event.keystroke.key != "tab" || modifiers.control || modifiers.alt || modifiers.platform {
            return;
        }
        let overlay = if window.has_active_dialog(cx) {
            Some(cx.global::<KeyPresses>().dialogs.clone())
        } else if window.has_active_sheet(cx) {
            Some(cx.global::<KeyPresses>().sheets.clone())
        } else {
            None
        };
        // Without a focus, or with the focus of a control that is gone, no element gets the press.
        let reaches_root = event.context_stack.iter().any(|context| context.contains("Root"));
        if overlay.is_none() && reaches_root {
            return;
        }
        for _ in 0..MAX_STEPS {
            if modifiers.shift {
                window.focus_prev();
            } else {
                window.focus_next();
            }
            if overlay
                .as_ref()
                .is_none_or(|overlay| overlay.contains_focused(window, cx))
            {
                break;
            }
        }
        cx.stop_propagation();
    })
    .detach();
}

/// The element around all dialogs. Tab stays inside it.
pub(crate) fn dialog_scope(cx: &App) -> Div {
    scope(cx, |presses| &presses.dialogs)
}

/// The element around the Sheet. Tab stays inside it.
pub(crate) fn sheet_scope(cx: &App) -> Div {
    scope(cx, |presses| &presses.sheets)
}

fn scope(cx: &App, focus: impl Fn(&KeyPresses) -> &FocusHandle) -> Div {
    match cx.try_global::<KeyPresses>() {
        Some(presses) => div().track_focus(focus(presses)),
        None => div(),
    }
}

/// The root element of a window needs this, so that it sees a release before its buttons do.
pub(crate) trait KeyPressGuard: InteractiveElement {
    fn guard_key_presses(self) -> Self {
        self.capture_key_up(|event: &KeyUpEvent, window: &mut Window, cx| {
            if matches!(event.keystroke.key.as_str(), "enter" | "space")
                && let Some(presses) = cx.try_global::<KeyPresses>()
                && presses.pressed_in != window.focused(cx)
            {
                window.prevent_default();
            }
        })
    }
}

impl<E: InteractiveElement> KeyPressGuard for E {}

#[cfg(test)]
pub(crate) fn scopes_for_test(cx: &App) -> (FocusHandle, FocusHandle) {
    let presses = cx.global::<KeyPresses>();
    (presses.dialogs.clone(), presses.sheets.clone())
}
