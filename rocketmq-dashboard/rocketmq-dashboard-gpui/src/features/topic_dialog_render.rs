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

//! The fields of the Topic forms and the result of each target.

use gpui::{
    App, Context, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div,
    prelude::FluentBuilder as _,
};
use gpui_component::{Disableable as _, Sizable as _, StyledExt as _, checkbox::Checkbox, input::Input, radio::Radio};
use rocketmq_dashboard_common::{TopicConfigValues, TopicFailureCode, TopicTargetMutationReport};

use crate::{
    components::{
        figures::{self, fact},
        focus_button::{FocusBorder as _, focus_button},
        form_dialog::{self, FormResult},
        outcome::{StepResult, step},
        states,
        target_picker::{self, TargetOption},
    },
    features::topics::{message_type_label, permission_label, topic_failure_code_label},
    i18n::{tr, tr_format},
    theme::ActivePalette as _,
};

use super::*;

const PERMISSIONS: [u8; 6] = [6, 7, 4, 5, 2, 3];

/// What the create and the edit form show in their shared fields.
struct ConfigFields<'a> {
    name: &'static str,
    read_queues: &'a Entity<InputState>,
    write_queues: &'a Entity<InputState>,
    permission: Option<TopicPermission>,
    message_type: Option<TopicMessageType>,
    ordered: Option<bool>,
    /// The values that the edit started from.
    baseline: Option<TopicConfigValues>,
}

fn labelled(label: &'static str, control: impl IntoElement, cx: &App) -> gpui::Div {
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_1()
        .child(div().text_sm().text_color(cx.palette().secondary_text).child(tr(label)))
        .child(control)
}

fn hint(text: impl Into<gpui::SharedString>, cx: &App) -> gpui::Div {
    div()
        .w_full()
        .whitespace_normal()
        .text_xs()
        .text_color(cx.palette().auxiliary_text)
        .child(text.into())
}

fn broker_value(value: String, cx: &App) -> gpui::Div {
    hint(tr_format!("Broker value: %{value}", value = value), cx)
}

impl TopicDialogForm {
    fn is_locked(&self) -> bool {
        !matches!(self.state.submission, TopicSubmissionState::Idle)
    }

    fn set_permission(&mut self, value: TopicPermission) {
        match &mut self.inputs {
            TopicDialogInputs::Create { permission, .. } => *permission = Some(value),
            TopicDialogInputs::Edit(inputs) => inputs.permission = value,
            _ => {}
        }
    }

    fn set_message_type(&mut self, value: TopicMessageType) {
        match &mut self.inputs {
            TopicDialogInputs::Create { message_type, .. } => *message_type = Some(value),
            TopicDialogInputs::Edit(inputs) => inputs.message_type = value,
            _ => {}
        }
    }

    fn set_ordered(&mut self, value: bool) {
        match &mut self.inputs {
            TopicDialogInputs::Create { ordered, .. } => *ordered = Some(value),
            TopicDialogInputs::Edit(inputs) => inputs.ordered = value,
            _ => {}
        }
    }

    /// One option of a field. The form accepts it only before it was submitted.
    fn option(
        &self,
        id: impl Into<gpui::ElementId>,
        selector: String,
        label: String,
        checked: bool,
        choose: impl Fn(&mut Self) + 'static,
        cx: &mut Context<Self>,
    ) -> Radio {
        Radio::new(id)
            .focus_border()
            .debug_selector(move || selector.clone())
            .label(label)
            .checked(checked)
            .disabled(self.is_locked())
            .on_click(cx.listener(move |form, checked, _, cx| {
                if *checked && !form.is_locked() {
                    choose(form);
                    cx.notify();
                }
            }))
    }

    fn render_queue_count(
        &self,
        label: &'static str,
        selector: String,
        input: &Entity<InputState>,
        baseline: Option<u32>,
        cx: &App,
    ) -> gpui::Div {
        let changed = baseline
            .map(|value| value.to_string())
            .filter(|value| input.read(cx).value().trim() != value);
        labelled(
            label,
            div()
                .debug_selector(move || selector.clone())
                .child(Input::new(input).disabled(self.is_locked())),
            cx,
        )
        .children(changed.map(|value| broker_value(value, cx)))
    }

    fn render_config_fields(&self, fields: &ConfigFields<'_>, cx: &mut Context<Self>) -> gpui::Div {
        let name = fields.name;
        let baseline = fields.baseline;
        let changed_permission = baseline.filter(|base| Some(base.permission) != fields.permission);
        let changed_type = baseline.filter(|base| Some(base.message_type) != fields.message_type);
        let changed_order = baseline.filter(|base| Some(base.ordered) != fields.ordered);
        let permissions = PERMISSIONS
            .into_iter()
            .filter_map(|bits| TopicPermission::parse(bits.into()).ok().map(|value| (bits, value)))
            .map(|(bits, value)| {
                self.option(
                    ("topic-permission", usize::from(bits)),
                    format!("{name}-permission-{bits}"),
                    permission_label(Some(value)),
                    fields.permission == Some(value),
                    move |form| form.set_permission(value),
                    cx,
                )
            })
            .collect::<Vec<_>>();
        let message_types = [
            TopicMessageType::Normal,
            TopicMessageType::Fifo,
            TopicMessageType::Delay,
            TopicMessageType::Transaction,
            TopicMessageType::Unspecified,
        ]
        .into_iter()
        .enumerate()
        // A new Topic states its type. Only an existing one can have none.
        .filter(|(_, value)| baseline.is_some() || *value != TopicMessageType::Unspecified)
        .map(|(index, value)| {
            self.option(
                ("topic-message-type", index),
                format!("{name}-message-type-{index}"),
                message_type_label(value).to_owned(),
                fields.message_type == Some(value),
                move |form| form.set_message_type(value),
                cx,
            )
        })
        .collect::<Vec<_>>();
        let orders = [false, true].map(|value| {
            self.option(
                ("topic-ordered", usize::from(value)),
                format!("{name}-ordered-{value}"),
                ordered_label(value).to_owned(),
                fields.ordered == Some(value),
                move |form| form.set_ordered(value),
                cx,
            )
        });
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .child(
                div()
                    .grid()
                    .grid_cols(2)
                    .gap_3()
                    .child(self.render_queue_count(
                        "Read queues (1–128)",
                        format!("{name}-read-queues"),
                        fields.read_queues,
                        baseline.map(|base| base.read_queue_count),
                        cx,
                    ))
                    .child(self.render_queue_count(
                        "Write queues (1–128)",
                        format!("{name}-write-queues"),
                        fields.write_queues,
                        baseline.map(|base| base.write_queue_count),
                        cx,
                    )),
            )
            .child(
                labelled(
                    "Permission",
                    div().grid().grid_cols(2).gap_2().children(permissions),
                    cx,
                )
                .children(changed_permission.map(|base| broker_value(permission_label(Some(base.permission)), cx))),
            )
            .child(
                labelled(
                    "Message type",
                    div().flex().flex_wrap().gap_4().children(message_types),
                    cx,
                )
                .children(changed_type.map(|base| broker_value(message_type_label(base.message_type).to_owned(), cx))),
            )
            .child(
                labelled("Ordering", div().flex().flex_wrap().gap_4().children(orders), cx)
                    .children(changed_order.map(|base| broker_value(ordered_label(base.ordered).to_owned(), cx)))
                    .when(changed_order.is_some(), |field| {
                        field.child(hint(
                            tr("The order setting is also stored on the NameServers. That write can fail on its own."),
                            cx,
                        ))
                    }),
            )
    }

    fn render_targets(&self, name: &'static str, options: &[TargetOption], cx: &mut Context<Self>) -> gpui::Div {
        target_picker::render(
            name,
            options,
            self.is_locked(),
            |form: &mut Self, targets, selected, _| {
                if form.is_locked() {
                    return;
                }
                let values = match &mut form.inputs {
                    TopicDialogInputs::Create { selected_targets, .. } => selected_targets,
                    TopicDialogInputs::Edit(inputs) => &mut inputs.selected_targets,
                    _ => return,
                };
                for index in targets {
                    if let Some(value) = values.get_mut(*index) {
                        *value = selected;
                    }
                }
            },
            cx,
        )
    }

    fn render_edit(&self, draft: &TopicEditDraft, inputs: &TopicEditInputs, cx: &mut Context<Self>) -> gpui::Div {
        let options = draft
            .targets
            .iter()
            .zip(&inputs.selected_targets)
            .map(|(target, selected)| TargetOption {
                cluster: target.target.cluster_name().to_owned(),
                label: tr_format!(
                    "%{broker} · %{address} · version %{version}",
                    broker = target.target.broker_name(),
                    address = target.target.broker_address(),
                    version = figures::version(target.version),
                ),
                selected: *selected,
            })
            .collect::<Vec<_>>();
        let review = edit::prepare(draft, inputs, cx).ok();
        div()
            .child(fact(tr("Topic"), draft.topic.as_str().to_owned(), cx))
            .child(self.render_config_fields(
                &ConfigFields {
                    name: "topic-edit",
                    read_queues: &inputs.read_queues,
                    write_queues: &inputs.write_queues,
                    permission: Some(inputs.permission),
                    message_type: Some(inputs.message_type),
                    ordered: Some(inputs.ordered),
                    baseline: Some(draft.baseline),
                },
                cx,
            ))
            .child(self.render_targets("topic-edit", &options, cx))
            .children(review.map(|command| {
                div()
                    .debug_selector(|| "topic-edit-review".to_owned())
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(figures::section(tr("Changes"), None::<gpui::Div>, cx))
                    .children(command.targets.iter().map(|target| render_changes(target, command.patch, cx)))
            }))
            .child(hint(
                tr("Only changed fields are written, and only while a Broker still has the version shown here. A Broker that cannot check the version refuses the change."),
                cx,
            ))
    }

    fn render_fields(&self, cx: &mut Context<Self>) -> gpui::Div {
        match (&self.state.kind, &self.inputs) {
            (
                TopicDialogKind::Create(draft),
                TopicDialogInputs::Create {
                    topic,
                    read_queues,
                    write_queues,
                    selected_targets,
                    permission,
                    message_type,
                    ordered,
                },
            ) => {
                let options = draft
                    .targets
                    .iter()
                    .zip(selected_targets)
                    .map(|(target, selected)| TargetOption {
                        cluster: target.cluster_name().to_owned(),
                        label: format!("{} · {}", target.broker_name(), target.broker_address()),
                        selected: *selected,
                    })
                    .collect::<Vec<_>>();
                div()
                    .child(labelled(
                        "Topic name",
                        div()
                            .debug_selector(|| "topic-create-name".to_owned())
                            .child(Input::new(topic).disabled(self.is_locked())),
                        cx,
                    ))
                    .child(self.render_targets("topic-create", &options, cx))
                    .child(self.render_config_fields(
                        &ConfigFields {
                            name: "topic-create",
                            read_queues,
                            write_queues,
                            permission: *permission,
                            message_type: *message_type,
                            ordered: *ordered,
                            baseline: None,
                        },
                        cx,
                    ))
                    .child(hint(
                        tr("The Brokers are checked right before the Topic is created. Another client can still create the same Topic at that moment."),
                        cx,
                    ))
            }
            (TopicDialogKind::Edit(draft), TopicDialogInputs::Edit(inputs)) => self.render_edit(draft, inputs, cx),
            (TopicDialogKind::Send(draft), TopicDialogInputs::Send { key, tag, body }) => {
                let locked = self.is_locked();
                div()
                    .child(fact(tr("Topic"), draft.topic.as_str().to_owned(), cx))
                    .child(
                        div()
                            .grid()
                            .grid_cols(2)
                            .gap_3()
                            .child(labelled("Key", Input::new(key).disabled(locked), cx))
                            .child(labelled("Tag", Input::new(tag).disabled(locked), cx)),
                    )
                    .child(
                        labelled(
                            "Message body",
                            Input::new(body).h(gpui::px(160.)).disabled(locked),
                            cx,
                        )
                        .child(hint(tr("The body is cleared when this dialog closes."), cx)),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap_1()
                            .child(
                                Checkbox::new("topic-send-trace").focus_border()
                                    .debug_selector(|| "topic-send-trace".into())
                                    .label(tr("Enable producer Trace"))
                                    .checked(draft.trace_enabled)
                                    .disabled(locked)
                                    .on_click(cx.listener(|form, checked, _, cx| {
                                        if form.is_locked() {
                                            return;
                                        }
                                        if let TopicDialogKind::Send(draft) = &mut form.state.kind {
                                            draft.trace_enabled = *checked;
                                            cx.notify();
                                        }
                                    })),
                            )
                            .child(hint(tr("Records this message in the trace Topic of the cluster."), cx)),
                    )
            }
            (
                TopicDialogKind::ResetOffset { .. },
                TopicDialogInputs::Reset {
                    timestamp,
                    selected_cluster,
                },
            ) => div()
                .child(self.render_offset_target(selected_cluster.as_deref(), cx))
                .child(labelled(
                    "Reset to (UTC, YYYY-MM-DD HH:MM:SS or milliseconds)",
                    div()
                        .debug_selector(|| "topic-reset-timestamp".into())
                        .child(Input::new(timestamp).disabled(self.is_locked())),
                    cx,
                ))
                .child(states::notice(
                    NoticeTone::Warning,
                    tr("The group continues from the first message at or after this time. Messages can be consumed again, or passed over when the time is later than the current progress. Older Brokers only move offsets back."),
                    cx,
                )),
            (TopicDialogKind::SkipAccumulated { .. }, TopicDialogInputs::OffsetConfirmation { selected_cluster }) => {
                div()
                    .child(self.render_offset_target(selected_cluster.as_deref(), cx))
                    .child(states::notice(
                        NoticeTone::Warning,
                        tr("The group continues with new messages. Every message that waits in this Topic and cluster is passed over."),
                        cx,
                    ))
            }
            (TopicDialogKind::DeleteTopic { topic, clusters }, TopicDialogInputs::DeleteTopic { confirmation }) => div()
                .child(fact(tr("Topic"), topic.as_str().to_owned(), cx))
                .child(fact(tr("Clusters"), clusters.join(", "), cx))
                .child(states::notice(
                    NoticeTone::Danger,
                    tr("The Topic is deleted from every Broker of these clusters. Its messages can no longer be read."),
                    cx,
                ))
                .child(labelled(
                    "Type the complete Topic name",
                    div()
                        .debug_selector(|| "topic-delete-confirmation".into())
                        .child(Input::new(confirmation).disabled(self.is_locked())),
                    cx,
                )),
            (TopicDialogKind::DeleteBroker { topic, target }, TopicDialogInputs::Confirmation) => div()
                .child(fact(tr("Topic"), topic.as_str().to_owned(), cx))
                .child(fact(
                    tr("Broker"),
                    format!(
                        "{} / {} / {}",
                        target.cluster_name(),
                        target.broker_name(),
                        target.broker_address()
                    ),
                    cx,
                ))
                .child(states::notice(
                    NoticeTone::Danger,
                    tr("The Topic is deleted from this Broker only. Its messages there can no longer be read. Other Brokers keep the Topic."),
                    cx,
                )),
            _ => div(),
        }
    }

    /// The Topic, the group and the cluster of an offset action. A single cluster is fixed and more
    /// than one has to be chosen.
    fn render_offset_target(&self, selected_cluster: Option<&str>, cx: &mut Context<Self>) -> gpui::Div {
        let (topic, group, clusters) = match &self.state.kind {
            TopicDialogKind::ResetOffset {
                topic,
                consumer_group,
                clusters,
                ..
            }
            | TopicDialogKind::SkipAccumulated {
                topic,
                consumer_group,
                clusters,
                ..
            } => (topic, consumer_group, clusters),
            _ => return div(),
        };
        let facts = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_2()
            .child(fact(tr("Topic"), topic.as_str().to_owned(), cx))
            .child(fact(tr("Consumer group"), group.clone(), cx));
        if let [cluster] = clusters.as_slice() {
            return facts.child(fact(tr("Cluster"), cluster.clone(), cx));
        }
        let options = clusters
            .iter()
            .enumerate()
            .map(|(index, cluster)| {
                let value = cluster.clone();
                self.option(
                    ("topic-offset-cluster", index),
                    format!("topic-offset-cluster-{index}"),
                    cluster.clone(),
                    selected_cluster == Some(cluster.as_str()),
                    move |form| match &mut form.inputs {
                        TopicDialogInputs::Reset { selected_cluster, .. }
                        | TopicDialogInputs::OffsetConfirmation { selected_cluster } => {
                            *selected_cluster = Some(value.clone());
                        }
                        _ => {}
                    },
                    cx,
                )
            })
            .collect::<Vec<_>>();
        facts.child(labelled(
            "Cluster",
            div().flex().flex_col().gap_2().children(options),
            cx,
        ))
    }

    /// The Brokers whose configuration changed since the review, and the two ways to go on.
    fn render_conflicts(&self, cx: &mut Context<Self>) -> Option<gpui::Div> {
        let TopicSubmissionState::FieldsCompleted {
            result,
            submitted_patch,
        } = &self.state.submission
        else {
            return None;
        };
        if result.edit.conflicts.is_empty() {
            return None;
        }
        let choice = |id: &'static str, label: &'static str, adopt: bool, cx: &mut Context<Self>| {
            focus_button(id)
                .label(tr(label))
                .debug_selector(move || id.to_owned())
                .small()
                .outline()
                .on_click(cx.listener(move |form, _, window, cx| form.resolve_conflict(adopt, window, cx)))
        };
        Some(
            div()
                .debug_selector(|| "topic-edit-conflicts".to_owned())
                .w_full()
                .flex()
                .flex_col()
                .gap_2()
                .child(figures::section(tr("Changed since the review"), None::<gpui::Div>, cx))
                .child(hint(
                    tr("These Brokers have a newer configuration. The values show what your changes would do there. The next attempt includes only these Brokers."),
                    cx,
                ))
                .children(
                    result
                        .edit
                        .conflicts
                        .iter()
                        .map(|target| render_changes(target, *submitted_patch, cx)),
                )
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .gap_2()
                        .child(choice("topic-edit-keep-submitted", "Keep my changes", false, cx))
                        .child(choice("topic-edit-adopt-authoritative", "Use the Broker values", true, cx)),
                ),
        )
    }

    fn render_result(&self, cx: &mut Context<Self>) -> FormResult {
        let Some((tone, summary)) = self.result_summary() else {
            return FormResult::None;
        };
        let notice =
            div().child(states::notice(tone, summary, cx).debug_selector(|| "topic-dialog-summary".to_owned()));
        match self.report() {
            Some(report) => FormResult::Report(
                notice
                    .child(render_report(report, cx))
                    .children(self.render_conflicts(cx)),
            ),
            None => FormResult::Notice(notice),
        }
    }
}

impl Render for TopicDialogForm {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        // The outcome of an edit replaces the fields. A conflict brings them back.
        let edited = matches!(self.state.submission, TopicSubmissionState::FieldsCompleted { .. });
        let fields = (!edited).then(|| self.render_fields(cx));
        let result = self.render_result(cx);
        form_dialog::body("topic-dialog", &self.focus, fields, result, window)
    }
}

fn ordered_label(ordered: bool) -> &'static str {
    if ordered { tr("Ordered") } else { tr("Unordered") }
}

/// Lists what a patch changes on one Broker, from its current values.
fn render_changes(target: &TopicConfigTargetView, patch: TopicConfigFieldsPatch, cx: &App) -> gpui::Div {
    let palette = cx.palette();
    let changes = edit::changes(target, patch);
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_1()
        .text_sm()
        .child(div().font_medium().text_color(palette.heading).child(tr_format!(
            "%{cluster} / %{broker} · version %{version}",
            cluster = target.target.cluster_name(),
            broker = target.target.broker_name(),
            version = figures::version(target.version),
        )))
        .when(changes.is_empty(), |list| {
            list.child(hint(tr("The Broker already has these values."), cx))
        })
        .children(
            changes
                .into_iter()
                .map(|change| div().text_color(palette.text).child(change)),
        )
}

fn render_report(report: &TopicMutationReport, cx: &App) -> gpui::Div {
    let mut targets = report.targets.iter().collect::<Vec<_>>();
    targets.sort_by_key(|target| queue_order(&target.target));
    div()
        .debug_selector(|| "topic-dialog-outcome".to_owned())
        .w_full()
        .children(targets.into_iter().map(|target| {
            let reason = target.failure.map(|code| topic_failure_code_label(code).to_owned());
            step(target_label(target), step_result(target), reason, cx)
        }))
}

fn step_result(target: &TopicTargetMutationReport) -> StepResult {
    match target.failure {
        _ if target.applied => StepResult::Applied,
        None | Some(TopicFailureCode::Unconfirmed) => StepResult::Unconfirmed,
        Some(_) => StepResult::NotApplied,
    }
}

fn target_label(target: &TopicTargetMutationReport) -> String {
    match target.target.as_str() {
        "order_topic_config" | "order-configuration" => tr("Order setting on the NameServers").to_owned(),
        name => name.to_owned(),
    }
}

/// Puts "queue 10" after "queue 9".
fn queue_order(target: &str) -> (&str, u32) {
    let name = target.trim_end_matches(|character: char| character.is_ascii_digit());
    (name, target[name.len()..].parse().unwrap_or_default())
}
