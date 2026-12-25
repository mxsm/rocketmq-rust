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

//! The form that creates, changes or deletes one ACL user.

use gpui::{
    App, AppContext as _, Context, Div, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Window, div,
};
use gpui_component::{
    Disableable as _,
    checkbox::Checkbox,
    input::{Input, InputEvent, InputState},
};
use rocketmq_dashboard_common::*;

use super::acl_form::{self, AclAttempt, AclFormMode, fixed, options, radio, status_label, user_type_label};
use crate::{
    components::{
        focus_button::FocusBorder as _,
        form_dialog::{self, CommandForm, labeled, single_line},
        states::{self, NoticeTone},
    },
    i18n::tr,
    theme::ActivePalette as _,
};

pub struct AclUserDialog {
    pub username: Entity<InputState>,
    pub password: Entity<InputState>,
    pub user_type: String,
    pub status: String,
    pub replace_password: bool,
    pub attempt: AclAttempt,
    _username: Subscription,
    /// The input of the password is replaced when it is cleared.
    _password: Subscription,
}

fn on_change(form: &mut AclUserDialog, _: Entity<InputState>, event: &InputEvent, cx: &mut Context<AclUserDialog>) {
    if matches!(event, InputEvent::Change) {
        form.attempt.input_changed();
        cx.notify();
    }
}

fn password_input(window: &mut Window, cx: &mut Context<InputState>) -> InputState {
    InputState::new(window, cx).masked(true).validate(single_line)
}

impl AclUserDialog {
    pub fn new(
        scope: AclScope,
        user: Option<AclUser>,
        mode: AclFormMode,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let username = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .default_value(user.as_ref().map_or_else(String::new, |user| user.username.clone()))
        });
        let password = cx.new(|cx| password_input(window, cx));
        let value = |value: Option<&String>, default: &str| match (value, mode) {
            (Some(value), _) => value.clone(),
            (None, AclFormMode::Create) => default.to_owned(),
            (None, _) => tr("Unknown").to_owned(),
        };
        Self {
            _username: cx.subscribe(&username, on_change),
            _password: cx.subscribe(&password, on_change),
            username,
            password,
            user_type: value(user.as_ref().and_then(|user| user.user_type.as_ref()), "Normal"),
            status: value(user.as_ref().and_then(|user| user.status.as_ref()), "enable"),
            replace_password: mode == AclFormMode::Create,
            attempt: AclAttempt::new(scope, user.map(|user| user.target.clone()), mode, cx),
        }
    }

    /// Replace the old state as well as its Entity, so retained handles cannot undo a cleared secret.
    pub fn clear_secret(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.password
            .update(cx, |input, cx| *input = password_input(window, cx));
        self.password = cx.new(|cx| password_input(window, cx));
        self._password = cx.subscribe(&self.password, on_change);
    }

    pub fn prepare(&self, cx: &App) -> Result<AclCommand, &'static str> {
        let username = self.username.read(cx).value().trim().to_owned();
        let change = if self.attempt.mode == AclFormMode::Delete {
            AclChange::DeleteUser { username }
        } else {
            let password = self
                .replace_password
                .then(|| AclSecret::new(self.password.read(cx).value().to_string()));
            let wrong = password
                .as_ref()
                .is_some_and(|password| password.expose().is_empty() || password.expose().len() > 1024);
            if wrong && !username.is_empty() && !self.attempt.is_locked() {
                return Err("Enter a password of at most 1,024 bytes.");
            }
            AclChange::SaveUser {
                create: self.attempt.mode == AclFormMode::Create,
                username,
                password,
                user_type: self.user_type.clone(),
                status: self.status.clone(),
            }
        };
        self.attempt.command(
            change,
            "Enter a username of at most 255 bytes without control characters.",
        )
    }

    fn render_password(&self, cx: &mut Context<Self>) -> Option<Div> {
        if matches!(self.attempt.mode, AclFormMode::Delete | AclFormMode::View) {
            return None;
        }
        let locked = self.attempt.is_locked();
        if self.attempt.attempted {
            return self
                .replace_password
                .then(|| fixed("Password", tr("Removed from this form after it was sent."), cx));
        }
        let change = (self.attempt.mode == AclFormMode::Edit).then(|| {
            Checkbox::new("acl-change-password")
                .focus_border()
                .debug_selector(|| "acl-change-password".into())
                .label(tr("Change password"))
                .checked(self.replace_password)
                .disabled(locked)
                .on_click(cx.listener(|form, checked, window, cx| {
                    form.attempt.input_changed();
                    form.replace_password = *checked;
                    form.clear_secret(window, cx);
                    if *checked {
                        form.password.update(cx, |input, cx| input.focus(window, cx));
                    }
                    cx.notify();
                }))
        });
        let input = self.replace_password.then(|| {
            labeled(
                if change.is_some() { "New password" } else { "Password" },
                div()
                    .debug_selector(|| "acl-password".into())
                    .child(Input::new(&self.password).mask_toggle().disabled(locked)),
                Some("Up to 1,024 bytes. The Dashboard does not store it."),
                cx,
            )
        });
        let unchanged = (!self.replace_password).then(|| {
            div()
                .text_xs()
                .text_color(cx.palette().auxiliary_text)
                .child(tr("The password of this user stays as it is."))
        });
        Some(
            div()
                .w_full()
                .flex()
                .flex_col()
                .gap_2()
                .children(change)
                .children(input)
                .children(unchanged),
        )
    }

    fn render_fields(&self, cx: &mut Context<Self>) -> Div {
        let mode = self.attempt.mode;
        let locked = self.attempt.is_locked();
        let username = self.username.read(cx).value();
        let fields = div().child(self.attempt.render_targets(cx));
        if matches!(mode, AclFormMode::Delete | AclFormMode::View) {
            let notice = if mode == AclFormMode::Delete {
                states::notice(
                    NoticeTone::Warning,
                    tr("Clients that sign in as this user lose access to the Broker."),
                    cx,
                )
            } else {
                states::notice(
                    NoticeTone::Info,
                    tr("Read-only: unknown or unsupported user fields."),
                    cx,
                )
            };
            let password = (mode == AclFormMode::View).then(|| fixed("Password", tr("Not shown here"), cx));
            return fields.child(notice).child(
                div()
                    .w_full()
                    .child(fixed("Username", username, cx))
                    .child(fixed("User type", user_type_label(&self.user_type).to_owned(), cx))
                    .child(fixed("Status", status_label(&self.status).to_owned(), cx))
                    .children(password),
            );
        }
        let identity = if mode == AclFormMode::Create {
            labeled(
                "Username",
                div()
                    .debug_selector(|| "acl-username".into())
                    .child(Input::new(&self.username).disabled(locked)),
                None,
                cx,
            )
        } else {
            fixed("Username", username, cx)
        };
        let types = ACL_USER_TYPES.iter().enumerate().map(|(index, value)| {
            radio(
                "acl-user-type",
                index,
                user_type_label(value),
                self.user_type == *value,
                locked,
                |form: &mut Self, _, _| form.user_type = (*value).into(),
                cx,
            )
        });
        let types = options().children(types.collect::<Vec<_>>());
        let statuses = ACL_USER_STATUSES.iter().enumerate().map(|(index, value)| {
            radio(
                "acl-user-status",
                index,
                status_label(value),
                self.status == *value,
                locked,
                |form: &mut Self, _, _| form.status = (*value).into(),
                cx,
            )
        });
        let statuses = options().children(statuses.collect::<Vec<_>>());
        fields
            .child(identity)
            .children(self.render_password(cx))
            .child(labeled(
                "User type",
                types,
                Some("A super user passes every permission check of the Broker."),
                cx,
            ))
            .child(labeled("Status", statuses, None, cx))
    }
}

impl CommandForm for AclUserDialog {
    fn title(&self) -> &'static str {
        match self.attempt.mode {
            AclFormMode::Create => "Create a user",
            AclFormMode::Edit => "Edit the user",
            AclFormMode::Delete => "Delete the user",
            AclFormMode::View => "User",
        }
    }

    fn confirm_label(&self) -> &'static str {
        match self.attempt.mode {
            AclFormMode::Create => "Create user",
            AclFormMode::Edit | AclFormMode::View => "Save user",
            AclFormMode::Delete => "Delete user",
        }
    }

    fn is_destructive(&self) -> bool {
        self.attempt.mode == AclFormMode::Delete
    }

    fn can_submit(&self) -> bool {
        self.attempt.mode != AclFormMode::View
    }

    fn is_submitted(&self) -> bool {
        self.attempt.attempted
    }

    /// The application owns an accepted write, so the form can close at any time.
    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.attempt.focus
    }
}

impl Render for AclUserDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let fields = self.render_fields(cx);
        let result = self.attempt.render_result(cx);
        form_dialog::body(acl_form::DIALOG, &self.attempt.focus, Some(fields), result, window)
    }
}
