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

//! What the forms for ACL users and policy entries share: the frozen targets, one attempt and its result.

use gpui::{
    App, Context, Div, ElementId, FocusHandle, InteractiveElement as _, ParentElement as _, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Window, div, px,
};
use gpui_component::radio::Radio;
use rocketmq_dashboard_common::*;

use crate::{
    components::{
        figures::{fact, section},
        form_dialog::FormResult,
        outcome::{self, StepResult},
        states::{self, NoticeTone},
    },
    i18n::{tr, tr_context, tr_format},
    theme::ActivePalette as _,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AclFormMode {
    Create,
    Edit,
    Delete,
    /// The Broker returned values that this version cannot write back.
    View,
}

/// The targets of a form and what became of its only attempt.
pub struct AclAttempt {
    pub scope: AclScope,
    pub targets: Vec<BrokerIdentity>,
    pub mode: AclFormMode,
    pub busy: bool,
    /// Whether the command was handed over. The form never sends another one.
    pub attempted: bool,
    pub error: Option<&'static str>,
    pub result: Option<AclWriteResult>,
    pub focus: FocusHandle,
}

impl AclAttempt {
    /// An existing record belongs to one Broker. A new one is written to the whole scope.
    pub fn new(scope: AclScope, target: Option<BrokerIdentity>, mode: AclFormMode, cx: &App) -> Self {
        Self {
            targets: target.map_or_else(|| scope.targets().to_vec(), |target| vec![target]),
            scope,
            mode,
            busy: false,
            attempted: false,
            error: None,
            result: None,
            focus: cx.focus_handle(),
        }
    }

    pub fn is_locked(&self) -> bool {
        self.busy || self.attempted || self.mode == AclFormMode::View
    }

    pub fn start(&mut self) {
        self.attempted = true;
        self.busy = true;
        self.error = None;
    }

    pub fn fail(&mut self, error: &'static str) {
        self.busy = false;
        self.error = Some(error);
    }

    /// A correction removes the error about the earlier input.
    pub fn input_changed(&mut self) {
        if !self.attempted {
            self.error = None;
        }
    }

    pub fn finish(&mut self, result: AclWriteResult) {
        self.busy = false;
        self.result = Some(result);
    }

    pub fn command(&self, change: AclChange, invalid: &'static str) -> Result<AclCommand, &'static str> {
        if self.is_locked() {
            return Err(LOCKED);
        }
        let command = AclCommand {
            scope: self.scope.clone(),
            targets: self.targets.clone(),
            change,
        };
        match command.validate() {
            Ok(()) => Ok(command),
            Err(AclValidationError::Scope) => Err(SCOPE_CHANGED),
            Err(_) => Err(invalid),
        }
    }

    pub fn render_targets(&self, cx: &App) -> Div {
        let palette = cx.palette();
        let count = div()
            .text_sm()
            .text_color(palette.auxiliary_text)
            .child(self.targets.len().to_string());
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_1()
            .child(section(tr("Brokers"), Some(count), cx))
            .child(
                div()
                    .id("acl-form-targets")
                    .debug_selector(|| "acl-form-targets".into())
                    .w_full()
                    .max_h(px(96.))
                    .overflow_y_scroll()
                    .on_scroll_wheel(|_, _, cx| cx.stop_propagation())
                    .text_sm()
                    .text_color(palette.text)
                    .children(
                        self.targets
                            .iter()
                            .map(|target| div().w_full().child(target_label(target))),
                    ),
            )
    }

    pub fn render_result(&self, cx: &App) -> FormResult {
        let notice = |tone, text: String| div().child(states::notice(tone, text, cx));
        if self.busy {
            return FormResult::Notice(notice(
                NoticeTone::Info,
                tr("Writing to the Brokers… This continues when you close the dialog.").into(),
            ));
        }
        if let Some(result) = &self.result {
            return FormResult::Report(
                notice(NoticeTone::Warning, tr(PARTLY_CONFIRMED).into()).child(render_steps(
                    result,
                    self.mode == AclFormMode::Create,
                    cx,
                )),
            );
        }
        match self.error {
            Some(error) if self.attempted => FormResult::Report(notice(
                NoticeTone::Danger,
                tr_format!(
                    "%{error} This form does not send again. Close it and check the records.",
                    error = tr(error)
                ),
            )),
            Some(error) => FormResult::Notice(notice(NoticeTone::Danger, tr(error).into())),
            None => FormResult::None,
        }
    }
}

/// Names the dialog and its parts.
pub const DIALOG: &str = "acl-dialog";
const LOCKED: &str = "This form does not send again. Close it and check the records.";
pub const SCOPE_CHANGED: &str = "Scope changed. Close and confirm it again.";
pub const PARTLY_CONFIRMED: &str = "Not every Broker confirmed the change. Check the records before you try again.";

/// The result of a write on each Broker.
pub fn render_steps(result: &AclWriteResult, created: bool, cx: &App) -> Div {
    div()
        .w_full()
        .children(result.targets.iter().enumerate().map(|(index, target)| {
            let (step, reason) = match target.state {
                AclWriteState::Applied => (StepResult::Applied, None),
                AclWriteState::Unknown => (StepResult::Unconfirmed, Some(AclFailure::Unknown.summary())),
                // The check before a write also finds a record that was created in the meantime.
                AclWriteState::Rejected(AclFailure::Invalid) if created => (
                    StepResult::NotApplied,
                    Some("The record already exists on this Broker, or the Broker does not accept it."),
                ),
                AclWriteState::Rejected(failure) => (StepResult::NotApplied, Some(failure.summary())),
            };
            let reason = reason.map(|reason| tr(reason).to_owned());
            outcome::step(target_label(&target.target), step, reason, cx)
                .debug_selector(move || format!("acl-write-target-{index}"))
        }))
}

pub fn target_label(target: &BrokerIdentity) -> String {
    format!("{} · ID {} · {}", target.broker_name, target.broker_id, target.address)
}

/// One of several exclusive values.
pub fn radio<F: Render>(
    name: &'static str,
    index: usize,
    label: impl Into<SharedString>,
    checked: bool,
    locked: bool,
    choose: impl Fn(&mut F, &mut Window, &mut Context<F>) + 'static,
    cx: &mut Context<F>,
) -> Radio {
    Radio::new(ElementId::from((name, index)))
        .debug_selector(move || format!("{name}-{index}"))
        .label(label.into())
        .checked(checked)
        .disabled(locked)
        .on_click(cx.listener(move |form, checked, window, cx| {
            if *checked {
                choose(form, window, cx);
                cx.notify();
            }
        }))
}

/// A form control below its label, with a line that says what it accepts.
pub fn labeled(label: &'static str, control: Div, hint: Option<&'static str>, cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_1()
        .child(div().text_sm().text_color(palette.secondary_text).child(tr(label)))
        .child(control)
        .children(hint.map(|hint| {
            div()
                .w_full()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .child(tr(hint))
        }))
}

pub fn options() -> Div {
    div().w_full().flex().flex_wrap().gap_x_4().gap_y_2().text_sm()
}

/// A value that the form does not change.
pub fn fixed(label: &'static str, value: impl Into<SharedString>, cx: &App) -> Div {
    fact(tr(label), value, cx)
}

/// Values that this version does not know keep the text of the Broker.
pub fn user_type_label(value: &str) -> &str {
    match value {
        "Normal" => tr_context("acl.userType.Normal", "Normal"),
        value => tr(value),
    }
}

pub fn status_label(value: &str) -> &str {
    match value {
        "enable" => tr("Enabled"),
        "disable" => tr("Disabled"),
        value => value,
    }
}

pub fn action_label(value: &str) -> &str {
    match value {
        "Pub" => tr_context("acl.action.Pub", "Pub"),
        "Publish" => tr_context("acl.action.Publish", "Publish"),
        "Sub" => tr_context("acl.action.Sub", "Sub"),
        "Subscribe" => tr_context("acl.action.Subscribe", "Subscribe"),
        value => tr(value),
    }
}

/// An entry without source addresses applies everywhere.
pub fn sources_label(source_ips: &[String]) -> String {
    if source_ips.is_empty() {
        tr("Any source").to_owned()
    } else {
        source_ips.join(", ")
    }
}
