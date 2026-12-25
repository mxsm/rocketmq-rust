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

//! The form that ends all sessions of one user.

use gpui::{
    AppContext as _, Context, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _, Render,
    Styled as _, Subscription, Window, div,
};
use gpui_component::input::{Input, InputEvent, InputState};

use crate::{
    components::{
        figures::fact,
        form_dialog::{self, CommandForm, FormResult, labeled, single_line},
        states::{self, NoticeTone},
    },
    i18n::tr,
    services::sessions::RevokeAllRequest,
    state::UiError,
};

/// Names the dialog and its buttons.
pub(super) const DIALOG: &str = "sessions-revoke";

pub(super) struct RevokeDialog {
    username: String,
    /// Whether the command also ends the session of this Dashboard.
    ends_own_session: bool,
    pub confirmation: Entity<InputState>,
    busy: bool,
    pub error: Option<UiError>,
    focus: FocusHandle,
    _confirmation: Subscription,
}

fn confirmation_input(window: &mut Window, cx: &mut Context<InputState>) -> InputState {
    InputState::new(window, cx).validate(single_line)
}

fn on_change(form: &mut RevokeDialog, _: Entity<InputState>, event: &InputEvent, cx: &mut Context<RevokeDialog>) {
    if matches!(event, InputEvent::Change) && !form.busy && form.error.take().is_some() {
        cx.notify();
    }
}

impl RevokeDialog {
    pub fn new(username: String, ends_own_session: bool, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let confirmation = cx.new(|cx| confirmation_input(window, cx));
        Self {
            username,
            ends_own_session,
            _confirmation: cx.subscribe(&confirmation, on_change),
            confirmation,
            busy: false,
            error: None,
            focus: cx.focus_handle(),
        }
    }

    /// Takes the request when the typed name matches. The form then waits for the result.
    pub fn start(&mut self, cx: &mut Context<Self>) -> Option<RevokeAllRequest> {
        if self.busy {
            return None;
        }
        let request = RevokeAllRequest {
            username: self.username.clone(),
            confirmation: self.confirmation.read(cx).value().to_string(),
        };
        self.error = request.validate().err();
        self.busy = self.error.is_none();
        cx.notify();
        self.busy.then_some(request)
    }

    /// Ending sessions again changes nothing, so the form can be sent again after an error.
    pub fn fail(&mut self, error: UiError, cx: &mut Context<Self>) {
        self.busy = false;
        self.error = Some(error);
        cx.notify();
    }

    pub fn clear(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.confirmation
            .update(cx, |input, cx| *input = confirmation_input(window, cx));
        self.error = None;
        cx.notify();
    }
}

impl CommandForm for RevokeDialog {
    fn title(&self) -> &'static str {
        "Revoke the sessions of a user"
    }

    fn confirm_label(&self) -> &'static str {
        "Revoke all sessions"
    }

    fn is_destructive(&self) -> bool {
        true
    }

    fn is_submitted(&self) -> bool {
        self.busy
    }

    /// The application owns an accepted command, so the form can close at any time.
    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for RevokeDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let own = self.ends_own_session.then(|| {
            states::notice(
                NoticeTone::Danger,
                tr("This is your own username. Your session on this desktop ends too, and you must sign in again."),
                cx,
            )
            .debug_selector(|| "sessions-revoke-own".into())
        });
        let fields = div()
            .child(
                div()
                    .debug_selector(|| "sessions-revoke-target".into())
                    .w_full()
                    .child(fact(tr("Username"), self.username.clone(), cx)),
            )
            .child(states::notice(
                NoticeTone::Warning,
                tr("Every active session of this user ends, on each desktop that uses this storage. The other desktops notice it at their next protected action or validation, about every 5 seconds."),
                cx,
            ))
            .children(own)
            .child(labeled(
                "Type the exact username",
                div()
                    .debug_selector(|| "sessions-revoke-confirmation".into())
                    .child(Input::new(&self.confirmation).disabled(self.busy)),
                None,
                cx,
            ));
        let result = match &self.error {
            Some(error) => Some((NoticeTone::Danger, error.localized_summary())),
            None => self.busy.then(|| (NoticeTone::Info, tr("Revoking sessions…"))),
        };
        let result = result.map_or(FormResult::None, |(tone, summary)| {
            let notice = states::notice(tone, summary, cx).debug_selector(|| "sessions-revoke-notice".into());
            FormResult::Notice(div().child(notice))
        });
        form_dialog::body(DIALOG, &self.focus, Some(fields), result, window)
    }
}
