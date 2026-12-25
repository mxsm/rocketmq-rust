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

//! The form that creates, changes or deletes one resource entry of an ACL policy.

use gpui::{
    App, AppContext as _, Context, Div, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Window, div, px,
};
use gpui_component::{
    Disableable as _,
    checkbox::Checkbox,
    input::{Input, InputEvent, InputState},
};
use rocketmq_dashboard_common::*;

use super::{
    acl_form::{self, AclAttempt, AclFormMode, action_label, fixed, options, radio, sources_label},
    acl_store::AclEntryRow,
};
use crate::{
    components::{
        focus_button::FocusBorder as _,
        form_dialog::{self, CommandForm, labeled, single_line},
        states::{self, NoticeTone},
    },
    i18n::{placeholder, tr},
};

pub struct AclPolicyDialog {
    pub subject: Entity<InputState>,
    pub resource: Entity<InputState>,
    pub source_ips: Entity<InputState>,
    pub policy_type: String,
    pub actions: Vec<String>,
    pub decision: String,
    pub attempt: AclAttempt,
    _inputs: [Subscription; 3],
}

/// Says which part of a new or changed entry the Broker would not accept.
fn entry_error(entry: &AclPolicyEntry) -> Option<&'static str> {
    let resource_only = AclPolicyEntry {
        resource: entry.resource.clone(),
        actions: vec!["All".into()],
        source_ips: Vec::new(),
        decision: "Allow".into(),
    };
    if resource_only.validate().is_err() {
        Some("Enter the resource as Topic:name, Group:name, Cluster:name or *.")
    } else if entry.actions.is_empty() {
        Some("Choose at least one action.")
    } else if entry.validate().is_err() {
        Some("Enter up to 64 source addresses, CIDR blocks, wildcards or ranges, separated by commas.")
    } else {
        None
    }
}

impl AclPolicyDialog {
    pub fn new(
        scope: AclScope,
        selected: Option<AclEntryRow>,
        mode: AclFormMode,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let entry = selected.as_ref().and_then(|row| row.entry.as_ref());
        let input = |value: String, hint: &'static str, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(single_line)
                    .default_value(value)
                    .placeholder(placeholder(hint, window, cx))
            })
        };
        let text = |value: Option<&String>| value.cloned().unwrap_or_default();
        let subject = input(text(selected.as_ref().map(|row| &row.subject)), "User:name", window, cx);
        let resource = input(text(entry.map(|entry| &entry.resource)), "Topic:name", window, cx);
        let source_ips = input(
            entry.map_or_else(String::new, |entry| entry.source_ips.join(", ")),
            "Any source",
            window,
            cx,
        );
        let created = mode == AclFormMode::Create;
        let inputs = [&subject, &resource, &source_ips].map(|input| {
            cx.subscribe(input, |form: &mut Self, _, event, cx| {
                if matches!(event, InputEvent::Change) {
                    form.attempt.input_changed();
                    cx.notify();
                }
            })
        });
        Self {
            _inputs: inputs,
            subject,
            resource,
            source_ips,
            policy_type: selected
                .as_ref()
                .map_or_else(|| "Custom".into(), |row| row.policy_type.clone()),
            actions: entry.map_or_else(
                || if created { vec!["Pub".into()] } else { Vec::new() },
                |entry| entry.actions.clone(),
            ),
            decision: entry.map_or_else(
                || if created { "Allow".into() } else { String::new() },
                |entry| entry.decision.clone(),
            ),
            attempt: AclAttempt::new(scope, selected.map(|row| row.target), mode, cx),
        }
    }

    fn entry(&self, cx: &App) -> AclPolicyEntry {
        AclPolicyEntry {
            resource: self.resource.read(cx).value().trim().to_owned(),
            actions: self.actions.clone(),
            source_ips: self
                .source_ips
                .read(cx)
                .value()
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect(),
            decision: self.decision.clone(),
        }
    }

    pub fn prepare(&self, cx: &App) -> Result<AclCommand, &'static str> {
        const SUBJECT: &str = "Enter the subject as User:name, with at most 255 bytes.";
        let subject = self.subject.read(cx).value().trim().to_owned();
        let policy_type = self.policy_type.clone();
        let entry = self.entry(cx);
        if self.attempt.mode == AclFormMode::Delete {
            let change = AclChange::DeletePolicyEntry {
                subject,
                policy_type,
                resource: entry.resource,
            };
            return self.attempt.command(change, SUBJECT);
        }
        if subject.starts_with("User:")
            && !self.attempt.is_locked()
            && let Some(error) = entry_error(&entry)
        {
            return Err(error);
        }
        let change = AclChange::SavePolicy {
            create: self.attempt.mode == AclFormMode::Create,
            subject,
            policy_type,
            entry,
        };
        self.attempt.command(change, SUBJECT)
    }

    fn render_identity(&self, cx: &mut Context<Self>) -> Div {
        let block = div().w_full().flex().flex_col();
        if self.attempt.mode != AclFormMode::Create {
            return block
                .child(fixed("Subject", self.subject.read(cx).value(), cx))
                .child(fixed("Policy type", tr(&self.policy_type).to_owned(), cx))
                .child(fixed("Resource", self.resource.read(cx).value(), cx));
        }
        let locked = self.attempt.is_locked();
        let types = ACL_POLICY_TYPES.iter().enumerate().map(|(index, value)| {
            radio(
                "acl-policy-type",
                index,
                tr(value),
                self.policy_type == *value,
                locked,
                |form: &mut Self, _, _| form.policy_type = (*value).into(),
                cx,
            )
        });
        let types = options().children(types.collect::<Vec<_>>());
        block
            .gap_4()
            .child(labeled(
                "Subject",
                div()
                    .debug_selector(|| "acl-policy-subject".into())
                    .child(Input::new(&self.subject).disabled(locked)),
                Some("User:name, for example User:alice"),
                cx,
            ))
            .child(labeled("Policy type", types, None, cx))
            .child(labeled(
                "Resource",
                div()
                    .debug_selector(|| "acl-policy-resource".into())
                    .child(Input::new(&self.resource).disabled(locked)),
                Some("Topic:name, Group:name, Cluster:name or * for every resource"),
                cx,
            ))
    }

    fn render_permission(&self, cx: &mut Context<Self>) -> Div {
        let locked = self.attempt.is_locked();
        let decisions = ACL_DECISIONS.iter().enumerate().map(|(index, value)| {
            radio(
                "acl-decision",
                index,
                tr(value),
                self.decision == *value,
                locked,
                |form: &mut Self, _, _| form.decision = (*value).into(),
                cx,
            )
        });
        let decisions = options().children(decisions.collect::<Vec<_>>());
        let actions = ACL_ACTIONS.iter().enumerate().map(|(index, value)| {
            div().w(px(172.)).child(
                Checkbox::new(("acl-action", index))
                    .focus_border()
                    .debug_selector(move || format!("acl-action-{index}"))
                    .label(action_label(value).to_owned())
                    .checked(self.actions.iter().any(|action| action == value))
                    .disabled(locked)
                    .on_click(cx.listener(move |form, checked, _, cx| {
                        form.attempt.input_changed();
                        form.actions.retain(|action| action != value);
                        if *checked {
                            form.actions.push((*value).into());
                        }
                        cx.notify();
                    })),
            )
        });
        let actions = options().children(actions.collect::<Vec<_>>());
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap_4()
            .child(labeled("Decision", decisions, None, cx))
            .child(labeled("Actions", actions, None, cx))
            .child(labeled(
                "Source addresses",
                div()
                    .debug_selector(|| "acl-policy-source-ips".into())
                    .child(Input::new(&self.source_ips).disabled(locked)),
                Some("Addresses, CIDR blocks, wildcards or ranges, separated by commas. Empty means any source."),
                cx,
            ))
    }

    fn render_fields(&self, cx: &mut Context<Self>) -> Div {
        let fields = div().child(self.attempt.render_targets(cx));
        let notice = |tone, text: &'static str| states::notice(tone, tr(text), cx);
        let notice = match self.attempt.mode {
            AclFormMode::Create => None,
            AclFormMode::Edit => Some(notice(
                NoticeTone::Info,
                "Only this resource changes. The other resources of the subject stay as they are.",
            )),
            AclFormMode::Delete => Some(notice(
                NoticeTone::Warning,
                "Only this resource is removed from the policy. The other resources of the subject stay as they are.",
            )),
            AclFormMode::View => Some(notice(
                NoticeTone::Info,
                "Read-only: unknown fields or enum values. The Broker document is preserved.",
            )),
        };
        let fields = fields.children(notice).child(self.render_identity(cx));
        if matches!(self.attempt.mode, AclFormMode::Create | AclFormMode::Edit) {
            return fields.child(self.render_permission(cx));
        }
        let actions = self
            .actions
            .iter()
            .map(|action| action_label(action))
            .collect::<Vec<_>>()
            .join(", ");
        fields.child(
            div()
                .w_full()
                .child(fixed("Decision", tr(&self.decision).to_owned(), cx))
                .child(fixed("Actions", actions, cx))
                .child(fixed("Source addresses", sources_label(&self.entry(cx).source_ips), cx)),
        )
    }
}

impl CommandForm for AclPolicyDialog {
    fn title(&self) -> &'static str {
        match self.attempt.mode {
            AclFormMode::Create => "Create a policy entry",
            AclFormMode::Edit => "Edit the policy entry",
            AclFormMode::Delete => "Delete the policy entry",
            AclFormMode::View => "Policy entry",
        }
    }

    fn confirm_label(&self) -> &'static str {
        match self.attempt.mode {
            AclFormMode::Create => "Create entry",
            AclFormMode::Edit | AclFormMode::View => "Save entry",
            AclFormMode::Delete => "Delete entry",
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

impl Render for AclPolicyDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let fields = self.render_fields(cx);
        let result = self.attempt.render_result(cx);
        form_dialog::body(acl_form::DIALOG, &self.attempt.focus, Some(fields), result, window)
    }
}
