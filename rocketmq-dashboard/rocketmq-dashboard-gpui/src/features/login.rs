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

//! Login form state that owns stable GPUI input entities.

use std::fmt;

use gpui::{
    AppContext as _, Context, Entity, Focusable as _, InteractiveElement as _, IntoElement, ParentElement as _,
    Styled as _, Window, div, prelude::FluentBuilder as _,
};
use gpui_component::{
    Disableable as _, StyledExt as _,
    input::{Input, InputState},
};

use crate::i18n::{placeholder, tr};
use crate::state::{UiError, UiErrorCode};
use crate::{
    components::focus_button::{MainAction as _, focus_button},
    components::states,
    theme::ActivePalette as _,
};

/// Credentials held only for the duration of an authentication call.
///
/// This type never exposes sensitive contents through `Debug`.
pub struct LoginCredentials {
    username: String,
    password: String,
}

/// The invariant-preserving actions for a rejected Login submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LoginFailurePlan {
    clear_password: bool,
    focus_password: bool,
}

impl LoginFailurePlan {
    const fn rejected_authentication() -> Self {
        Self {
            clear_password: true,
            focus_password: true,
        }
    }
}

impl LoginCredentials {
    fn new(username: String, password: String) -> Self {
        Self { username, password }
    }

    /// Returns the username for the injected authentication service.
    pub fn username(&self) -> &str {
        &self.username
    }

    /// Returns the password only for the injected authentication service call.
    pub fn password(&self) -> &str {
        &self.password
    }
}

impl fmt::Debug for LoginCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoginCredentials")
            .field("username_available", &!self.username.is_empty())
            .field("password_available", &!self.password.is_empty())
            .finish()
    }
}

/// Without sign-in, everyone who opens the Dashboard reaches the protected pages.
pub(crate) fn confirm_disabled_sign_in() -> crate::components::dialog::Confirm {
    crate::components::dialog::Confirm::new(
            "Disable sign-in",
            "Everyone who opens this Dashboard can then use it without signing in. You can enable it again in Operations Settings.",
            "Disable sign-in",
        )
        .destructive()
}

/// Enter submits the form or moves the focus. Without this check the key would also type a line
/// break into the field that has the focus afterwards.
fn is_one_line(text: &str, _: &mut Context<InputState>) -> bool {
    !text.contains(['\r', '\n'])
}

/// Stable input state for the Login route.
///
/// The form intentionally does not derive `Debug`: it owns a password editor and must not create
/// an accidental credential logging path.
pub struct LoginForm {
    username: Entity<InputState>,
    password: Entity<InputState>,
    error: Option<UiError>,
    submitting: bool,
}

impl LoginForm {
    fn password_state(label: &'static str, window: &mut Window, cx: &mut Context<InputState>) -> InputState {
        InputState::new(window, cx)
            .multi_line(false)
            .validate(is_one_line)
            .placeholder(label)
            .masked(true)
    }

    /// Creates the two input entities once per Login route entry.
    pub fn new<T: 'static>(window: &mut Window, cx: &mut Context<T>) -> Self {
        let username = cx.new(|cx| {
            InputState::new(window, cx)
                .multi_line(false)
                .validate(is_one_line)
                .placeholder(placeholder("Username", window, cx))
        });
        let password = cx.new(|cx| Self::password_state(placeholder("Password", window, cx), window, cx));

        Self {
            username,
            password,
            error: None,
            submitting: false,
        }
    }

    /// Returns credentials only while a submit handler is executing.
    pub fn credentials(&self, cx: &gpui::App) -> LoginCredentials {
        let username = self.username.read(cx).value();
        let password = self.password.read(cx).value();
        LoginCredentials::new(
            username.trim_end_matches(['\r', '\n']).to_owned(),
            password.trim_end_matches(['\r', '\n']).to_owned(),
        )
    }

    /// Clears the password and focuses it after an authentication failure.
    pub fn recover_from_failure<T: 'static>(&mut self, error: UiError, window: &mut Window, cx: &mut Context<T>) {
        let plan = LoginFailurePlan::rejected_authentication();
        self.password.update(cx, |password, cx| {
            if plan.clear_password {
                // Replacing the editor also drops its undo/redo history. set_value alone leaves
                // previous password edits recoverable through the widget's Undo action.
                *password = Self::password_state(tr("Password"), window, cx);
            }
            if plan.focus_password {
                password.focus(window, cx);
            }
        });
        self.error = Some(error);
        self.submitting = false;
        cx.notify();
    }

    /// Removes the password when the user leaves the Login route or signs out.
    pub fn clear_submitted_password<T: 'static>(&mut self, window: &mut Window, cx: &mut Context<T>) {
        self.password.update(cx, |password, cx| {
            *password = Self::password_state(tr("Password"), window, cx)
        });
    }

    /// Removes the password editor history and visible submission state.
    pub fn clear_sensitive<T: 'static>(&mut self, window: &mut Window, cx: &mut Context<T>) {
        self.password.update(cx, |password, cx| {
            *password = Self::password_state(tr("Password"), window, cx)
        });
        self.error = None;
        self.submitting = false;
        cx.notify();
    }

    /// Marks the form busy and clears an older error.
    pub fn begin_submit<T: 'static>(&mut self, cx: &mut Context<T>) -> bool {
        if self.submitting {
            return false;
        }
        self.submitting = true;
        self.error = None;
        cx.notify();
        true
    }

    /// Returns whether duplicate submission must remain disabled.
    pub const fn is_submitting(&self) -> bool {
        self.submitting
    }

    /// Returns the stable editors for Enter-key wiring.
    pub fn inputs(&self) -> [Entity<InputState>; 2] {
        [self.username.clone(), self.password.clone()]
    }

    fn missing(&self, cx: &gpui::App) -> Option<&Entity<InputState>> {
        [&self.username, &self.password]
            .into_iter()
            .find(|input| input.read(cx).value().is_empty())
    }

    /// Focuses the first field that still needs a value.
    pub fn focus_missing<T: 'static>(&self, window: &mut Window, cx: &mut Context<T>) {
        let input = self.missing(cx).unwrap_or(&self.password).clone();
        input.update(cx, |input, cx| input.focus(window, cx));
    }

    /// Moves from a filled user name to the empty password. Returns whether the focus moved.
    pub fn focus_next_field<T: 'static>(&self, window: &mut Window, cx: &mut Context<T>) -> bool {
        let moves = !self.submitting
            && self.missing(cx) == Some(&self.password)
            && !self.password.focus_handle(cx).is_focused(window);
        if moves {
            self.focus_missing(window, cx);
        }
        moves
    }

    /// Rejects a submission with an empty field before it reaches the authentication service.
    pub fn accept_complete<T: 'static>(&mut self, window: &mut Window, cx: &mut Context<T>) -> bool {
        if self.submitting || self.missing(cx).is_none() {
            return true;
        }
        self.error = Some(UiError::new(
            "Enter the user name and the password.",
            UiErrorCode::Validation,
            false,
        ));
        self.focus_missing(window, cx);
        cx.notify();
        false
    }

    /// Cancels visible submission state after the configuration supersedes a request.
    pub fn cancel_submission<T: 'static>(&mut self, window: &mut Window, cx: &mut Context<T>) {
        self.password.update(cx, |password, cx| {
            *password = Self::password_state(tr("Password"), window, cx)
        });
        self.submitting = false;
        cx.notify();
    }

    #[cfg(test)]
    pub fn values(&self, cx: &gpui::App) -> (String, String) {
        (
            self.username.read(cx).value().to_string(),
            self.password.read(cx).value().to_string(),
        )
    }

    #[cfg(test)]
    pub fn password_entity_id(&self) -> gpui::EntityId {
        self.password.entity_id()
    }

    #[cfg(test)]
    pub fn error_summary(&self) -> Option<&str> {
        self.error.as_ref().map(UiError::summary)
    }

    #[cfg(test)]
    pub fn set_values<T: 'static>(
        &mut self,
        username: &'static str,
        password: &'static str,
        window: &mut Window,
        cx: &mut Context<T>,
    ) {
        self.username
            .update(cx, |input, cx| input.set_value(username, window, cx));
        self.password
            .update(cx, |input, cx| input.set_value(password, window, cx));
    }

    #[cfg(test)]
    pub fn focus_password<T: 'static>(&self, window: &mut Window, cx: &mut Context<T>) {
        self.password.update(cx, |password, cx| password.focus(window, cx));
    }

    /// Renders the labels, the two stable editors, the last failure and the submit button.
    pub fn render(
        &self,
        submit: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
        cx: &gpui::App,
    ) -> impl IntoElement {
        let palette = cx.palette();
        let field = |label: &'static str, input: Input| {
            div()
                .w_full()
                .min_w_0()
                .flex_shrink_0()
                .flex()
                .flex_col()
                .gap_2()
                .child(div().text_sm().font_medium().text_color(palette.text).child(tr(label)))
                .child(
                    input
                        .w_full()
                        .min_w_0()
                        .min_h(gpui::px(38.))
                        .flex_shrink_0()
                        .disabled(self.submitting),
                )
        };
        div()
            .w_full()
            .min_w_0()
            .h_auto()
            .flex_shrink_0()
            .flex()
            .flex_col()
            .gap_4()
            .child(field("Username", Input::new(&self.username)))
            .child(field("Password", Input::new(&self.password).mask_toggle()))
            .when_some(self.error.as_ref(), |this, error| {
                this.child(
                    states::notice(states::NoticeTone::Danger, error.localized_summary().to_owned(), cx)
                        .debug_selector(|| "login-error".to_owned()),
                )
            })
            .child(
                focus_button("login-submit")
                    .debug_selector(|| "login-submit".to_owned())
                    .label(if self.is_submitting() {
                        tr("Signing in…")
                    } else {
                        tr("Sign in")
                    })
                    .main_action()
                    .w_full()
                    .flex_shrink_0()
                    .loading(self.is_submitting())
                    .disabled(self.is_submitting())
                    .on_click(submit),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::LoginCredentials;
    use gpui::{
        AppContext as _, Context, IntoElement, ParentElement as _, Render, Styled as _, Window, div, point, px, size,
    };
    use gpui_component::Root;
    use std::{cell::RefCell, rc::Rc};

    struct Harness {
        login: super::LoginForm,
    }

    impl Render for Harness {
        fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(self.login.render(|_, _, _| {}, cx))
        }
    }

    #[gpui::test]
    fn cleared_password_editor_cannot_restore_a_secret_with_undo_or_redo(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let captured = Rc::new(RefCell::new(None));
        let capture = captured.clone();
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let harness = cx.new(|cx| Harness {
                login: super::LoginForm::new(window, cx),
            });
            capture.replace(Some(harness.clone()));
            Root::new(harness, window, cx)
        });
        let harness = captured.borrow_mut().take().unwrap();
        let retained = cx.update(|window, app| {
            harness.update(app, |view, cx| {
                let [_, retained] = view.login.inputs();
                retained.update(cx, |input, cx| input.insert("never-restore-this-password", window, cx));
                assert_eq!(retained.read(cx).value().as_str(), "never-restore-this-password");
                view.login.clear_sensitive(window, cx);
                assert_eq!(retained.entity_id(), view.login.password_entity_id());
                view.login.focus_password(window, cx);
                retained
            })
        });
        cx.run_until_parked();
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), size(px(800.), px(600.)), |_, _| root.clone());
        }
        cx.dispatch_action(gpui_component::input::Undo);
        cx.dispatch_action(gpui_component::input::Redo);
        cx.run_until_parked();
        cx.read(|app| assert!(retained.read(app).value().is_empty()));
    }

    #[test]
    fn credentials_debug_redacts_username_and_password() {
        let credentials = LoginCredentials::new("operator@example".to_owned(), "secret-password".to_owned());
        let debug = format!("{credentials:?}");

        assert!(!debug.contains("operator@example"));
        assert!(!debug.contains("secret-password"));
        assert!(debug.contains("username_available: true"));
        assert!(debug.contains("password_available: true"));
    }

    #[test]
    fn login_failure_clears_the_password_and_refocuses_its_input() {
        let plan = super::LoginFailurePlan::rejected_authentication();

        assert!(plan.clear_password);
        assert!(plan.focus_password);
    }
}
