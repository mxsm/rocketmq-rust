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

use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Div, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Window, div, px,
};
use gpui_component::{
    Disableable as _, Sizable as _,
    checkbox::Checkbox,
    input::{Input, InputEvent, InputState},
};
use rocketmq_dashboard_common::{
    EnvironmentId, MonitorRuleChange, MonitorRuleMutation, MonitorRuleView, MonitorThresholds,
};

use crate::{
    components::{
        figures::{fact, grouped},
        focus_button::{FocusBorder as _, focus_button},
        form_dialog::{self, CommandForm, FormResult, single_line},
        states::{self, NoticeTone},
    },
    i18n::{placeholder, tr, tr_format},
    state::{UiError, UiErrorCode},
    theme::{ActivePalette as _, NumericText as _},
};

/// Upper bounds of the stored thresholds.
const MAX_CONSUMERS: u64 = i32::MAX as u64;
const MAX_BACKLOG: u64 = i64::MAX as u64;

/// The UTC time of a write. An earlier version did not keep it.
pub(super) fn write_time(epoch_ms: Option<u64>) -> String {
    epoch_ms
        .and_then(|time| i64::try_from(time).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || tr("Unknown").to_owned(),
            |time| time.format("%Y-%m-%d %H:%M:%S").to_string(),
        )
}

/// Whether the text is a threshold up to `maximum`. An empty text is missing, not wrong.
fn is_out_of_range(text: &str, maximum: u64) -> bool {
    let text = text.trim();
    let is_stored =
        text.bytes().all(|byte| byte.is_ascii_digit()) && text.parse::<u64>().is_ok_and(|value| value <= maximum);
    !text.is_empty() && !is_stored
}

pub struct MonitorDialog {
    pub group: Entity<InputState>,
    pub min_count: Entity<InputState>,
    pub max_diff_total: Entity<InputState>,
    pub environment_id: EnvironmentId,
    environment_name: String,
    pub configuration_revision: u64,
    pub expected_revision: u64,
    pub deleting: bool,
    pub enabled: bool,
    pub busy: bool,
    pub error: Option<&'static str>,
    pub conflict: Option<Option<MonitorRuleView>>,
    adopt_legacy_id: Option<String>,
    editing: bool,
    /// Whether a threshold cannot be stored. An empty one is only reported when the form is submitted.
    out_of_range: bool,
    /// Whether the person kept the draft after a conflict and has to confirm it again.
    reconfirmed: bool,
    focus: FocusHandle,
    _inputs: [Subscription; 3],
}

impl MonitorDialog {
    pub fn new(
        environment_id: EnvironmentId,
        environment_name: String,
        configuration_revision: u64,
        rule: Option<MonitorRuleView>,
        deleting: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let input = |hint: &'static str, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(single_line)
                    .placeholder(placeholder(hint, window, cx))
            })
        };
        let group = input("Consumer group", window, cx);
        let min_count = input("Whole number", window, cx);
        let max_diff_total = input("Whole number", window, cx);
        if let Some(rule) = &rule {
            group.update(cx, |input, cx| input.set_value(rule.consumer_group.clone(), window, cx));
            if let Some(thresholds) = rule.thresholds {
                min_count.update(cx, |input, cx| {
                    input.set_value(thresholds.min_count.to_string(), window, cx)
                });
                max_diff_total.update(cx, |input, cx| {
                    input.set_value(thresholds.max_diff_total.to_string(), window, cx)
                });
            }
        }
        let inputs = [&group, &min_count, &max_diff_total].map(|input| {
            cx.subscribe(input, |form: &mut Self, _, event, cx| {
                if matches!(event, InputEvent::Change) {
                    form.error = None;
                    form.out_of_range = is_out_of_range(&form.min_count.read(cx).value(), MAX_CONSUMERS)
                        || is_out_of_range(&form.max_diff_total.read(cx).value(), MAX_BACKLOG);
                    cx.notify();
                }
            })
        });
        Self {
            _inputs: inputs,
            focus: cx.focus_handle(),
            out_of_range: false,
            reconfirmed: false,
            environment_name,
            group,
            min_count,
            max_diff_total,
            environment_id,
            configuration_revision,
            expected_revision: rule.as_ref().map_or(0, |rule| rule.revision),
            enabled: rule.as_ref().is_none_or(|rule| rule.enabled),
            adopt_legacy_id: rule
                .as_ref()
                .filter(|rule| rule.environment_id.is_none())
                .map(|rule| rule.legacy_id.clone()),
            editing: rule.is_some(),
            deleting,
            busy: false,
            error: None,
            conflict: None,
        }
    }

    pub fn prepare(&self, cx: &App) -> Result<MonitorRuleMutation, UiError> {
        if self.busy || self.conflict.is_some() {
            return Err(UiError::new(
                "Review the authoritative rule and reconfirm before submitting.",
                UiErrorCode::Validation,
                false,
            ));
        }
        let consumer_group = self.group.read(cx).value().trim().to_owned();
        let change = if self.deleting {
            MonitorRuleChange::Delete
        } else {
            let thresholds =
                MonitorThresholds::parse(&self.min_count.read(cx).value(), &self.max_diff_total.read(cx).value())
                    .map_err(|source| {
                        UiError::caused_by(
                            "Enter both thresholds as whole numbers within their range.",
                            UiErrorCode::Validation,
                            false,
                            source,
                        )
                    })?;
            MonitorRuleChange::Save {
                thresholds,
                enabled: self.enabled,
                adopt_legacy_id: self.adopt_legacy_id.clone(),
            }
        };
        let request = MonitorRuleMutation {
            environment_id: self.environment_id.clone(),
            consumer_group,
            expected_revision: self.expected_revision,
            change,
        };
        request.validate().map_err(|source| {
            UiError::caused_by("The Monitor rule is invalid.", UiErrorCode::Validation, false, source)
        })?;
        Ok(request)
    }

    pub fn fail(&mut self, summary: &'static str, cx: &mut Context<Self>) {
        self.error = Some(summary);
        cx.notify();
    }

    /// Keeps the draft beside the rule that is saved now. Nothing is sent until it is confirmed again.
    pub fn show_conflict(&mut self, latest: Option<MonitorRuleView>, cx: &mut Context<Self>) {
        self.busy = false;
        self.reconfirmed = false;
        self.conflict = Some(latest);
        cx.notify();
    }

    fn reconfirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.deleting && matches!(self.conflict, Some(None)) {
            return;
        }
        let Some(latest) = self.conflict.take() else {
            return;
        };
        self.expected_revision = latest.as_ref().map_or(0, |rule| rule.revision);
        self.editing = latest.is_some() || self.deleting;
        if latest.as_ref().is_none_or(|rule| rule.environment_id.is_some()) {
            self.adopt_legacy_id = None;
        }
        self.reconfirmed = true;
        // The button that had the focus is gone.
        window.focus(&self.focus);
        cx.notify();
    }

    fn render_thresholds(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let field = |name: &'static str, label: &'static str, input: &Entity<InputState>, maximum: u64| {
            let wrong = is_out_of_range(&input.read(cx).value(), maximum);
            div()
                .flex_1()
                .min_w(px(220.))
                .flex()
                .flex_col()
                .gap_1()
                .child(div().text_sm().text_color(palette.secondary_text).child(tr(label)))
                .child(
                    div()
                        .debug_selector(move || name.into())
                        .child(Input::new(input).disabled(self.busy || self.conflict.is_some())),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(if wrong {
                            palette.danger.base
                        } else {
                            palette.auxiliary_text
                        })
                        .child(tr_format!("0 to %{maximum}", maximum = grouped(maximum))),
                )
        };
        div()
            .w_full()
            .flex()
            .flex_wrap()
            .gap_3()
            .child(field(
                "monitor-min-count",
                "Fewest connected consumers",
                &self.min_count,
                MAX_CONSUMERS,
            ))
            .child(field(
                "monitor-max-diff-total",
                "Largest total backlog (messages)",
                &self.max_diff_total,
                MAX_BACKLOG,
            ))
    }

    /// The draft and the saved rule, value by value.
    fn render_conflict(&self, latest: Option<&MonitorRuleView>, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let text = match (latest.is_some(), self.deleting) {
            (true, _) => "This rule was changed after you opened it. Nothing was written and your input is kept.",
            (false, true) => "This rule was already deleted. There is nothing left to delete.",
            (false, false) => "This rule was deleted after you opened it. Saving your input creates it again.",
        };
        let row = |label: &'static str, draft: String, saved: String, heading: bool| {
            let color = if heading { palette.auxiliary_text } else { palette.text };
            div()
                .w_full()
                .flex()
                .gap_3()
                .text_sm()
                .child(
                    div()
                        .w(px(200.))
                        .flex_none()
                        .text_color(palette.secondary_text)
                        .child(tr(label)),
                )
                .when(!self.deleting, |line| {
                    line.child(div().flex_1().min_w_0().numeric().text_color(color).child(draft))
                })
                .child(div().flex_1().min_w_0().numeric().text_color(color).child(saved))
        };
        let state = |enabled: bool| tr(if enabled { "Enabled" } else { "Disabled" }).to_owned();
        let not_set = || tr("Not set").to_owned();
        let values = latest.map(|rule| {
            div()
                .debug_selector(|| "monitor-conflict-values".into())
                .w_full()
                .p_3()
                .flex()
                .flex_col()
                .gap_2()
                .rounded_lg()
                .border_1()
                .border_color(palette.rule)
                .child(row("", tr("Your input").into(), tr("Saved now").into(), true))
                .child(row(
                    "Fewest connected consumers",
                    self.min_count.read(cx).value().to_string(),
                    rule.thresholds
                        .map_or_else(not_set, |thresholds| thresholds.min_count.to_string()),
                    false,
                ))
                .child(row(
                    "Largest total backlog (messages)",
                    self.max_diff_total.read(cx).value().to_string(),
                    rule.thresholds
                        .map_or_else(not_set, |thresholds| thresholds.max_diff_total.to_string()),
                    false,
                ))
                .child(row("Status", state(self.enabled), state(rule.enabled), false))
                .child(row(
                    "Revision",
                    self.expected_revision.to_string(),
                    rule.revision.to_string(),
                    false,
                ))
                .child(row(
                    "Written (UTC)",
                    String::new(),
                    write_time(rule.updated_at_epoch_ms),
                    false,
                ))
        });
        let keep = (latest.is_some() || !self.deleting).then(|| {
            focus_button("monitor-reconfirm")
                .debug_selector(|| "monitor-reconfirm".into())
                .label(tr(if self.deleting {
                    "Delete the newer version"
                } else {
                    "Use my input"
                }))
                .small()
                .outline()
                .on_click(cx.listener(|form, _, window, cx| form.reconfirm(window, cx)))
        });
        div()
            .child(states::notice(NoticeTone::Warning, tr(text), cx).children(keep))
            .children(values)
    }

    fn render_fields(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let group = if self.editing {
            fact(tr("Consumer group"), self.group.read(cx).value(), cx).debug_selector(|| "monitor-group".into())
        } else {
            div()
                .flex()
                .flex_col()
                .gap_1()
                .child(
                    div()
                        .text_sm()
                        .text_color(palette.secondary_text)
                        .child(tr("Consumer group")),
                )
                .child(
                    div()
                        .debug_selector(|| "monitor-group".into())
                        .child(Input::new(&self.group).disabled(self.busy || self.conflict.is_some())),
                )
        };
        let quiet = |text: &'static str| {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_sm()
                .text_color(palette.secondary_text)
                .child(tr(text))
        };
        div()
            .child(fact(tr("Environment"), self.environment_name.clone(), cx))
            .child(group)
            .when(self.editing, |fields| {
                fields.child(fact(tr("Revision"), self.expected_revision.to_string(), cx))
            })
            .children(self.adopt_legacy_id.as_ref().map(|id| {
                states::notice(
                    NoticeTone::Info,
                    tr_format!(
                        "This rule of an earlier version has no environment. Saving assigns it to %{environment} and keeps its ID %{id}.",
                        environment = self.environment_name,
                        id = id
                    ),
                    cx,
                )
                .debug_selector(|| "monitor-adopt".into())
            }))
            .when(self.deleting, |fields| {
                fields.child(quiet("Only the stored rule is removed. The consumer group and its messages stay."))
            })
            .when(!self.deleting, |fields| {
                fields.child(self.render_thresholds(cx)).child(
                    div()
                        .w_full()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(
                            Checkbox::new("monitor-enabled").focus_border()
                                .debug_selector(|| "monitor-enabled".into())
                                .text_sm()
                                .label(tr("Enabled"))
                                .checked(self.enabled)
                                .disabled(self.busy || self.conflict.is_some())
                                .on_click(cx.listener(|form, checked, _, cx| {
                                    form.enabled = *checked;
                                    cx.notify();
                                })),
                        )
                        .child(
                            quiet("Only the setting is stored. The Dashboard does not evaluate rules and sends no notifications.")
                                .debug_selector(|| "monitor-enabled-explanation".into()),
                        ),
                )
            })
    }
}

impl CommandForm for MonitorDialog {
    fn title(&self) -> &'static str {
        if self.deleting {
            "Delete the rule"
        } else if self.adopt_legacy_id.is_some() {
            "Complete the rule"
        } else if self.editing {
            "Edit the rule"
        } else {
            "Create a rule"
        }
    }

    fn confirm_label(&self) -> &'static str {
        if self.deleting { "Delete rule" } else { "Save rule" }
    }

    fn is_destructive(&self) -> bool {
        self.deleting
    }

    fn can_submit(&self) -> bool {
        self.conflict.is_none() && !self.out_of_range
    }

    fn is_submitted(&self) -> bool {
        self.busy
    }

    /// The application owns an accepted write, so the form can close at any time.
    fn can_close(&self) -> bool {
        true
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

impl Render for MonitorDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let result = if let Some(latest) = &self.conflict {
            FormResult::Report(self.render_conflict(latest.as_ref(), cx))
        } else if self.busy {
            FormResult::Notice(div().child(states::notice(
                NoticeTone::Info,
                tr("Saving… This continues when you close the dialog."),
                cx,
            )))
        } else if let Some(error) = self.error {
            FormResult::Notice(
                div()
                    .child(states::notice(NoticeTone::Danger, tr(error), cx).debug_selector(|| "monitor-error".into())),
            )
        } else if self.reconfirmed {
            FormResult::Notice(div().child(states::notice(
                NoticeTone::Info,
                tr_format!(
                    "Not sent yet. Check your input, then confirm it for revision %{revision}.",
                    revision = self.expected_revision
                ),
                cx,
            )))
        } else {
            FormResult::None
        };
        form_dialog::body(
            "monitor-dialog",
            &self.focus,
            Some(self.render_fields(cx)),
            result,
            window,
        )
    }
}
