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

//! Official Topic dialog controls and redacted outcome rendering.

use crate::components::outcome::{StepResult, step};
use crate::features::topics::{topic_failure_code_label, topic_failure_stage_label};
use crate::i18n::{tr, tr_format};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    Context, InteractiveElement as _, IntoElement, ParentElement as _, Render, StatefulInteractiveElement as _,
    Styled as _, Window, div,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, button::Button, checkbox::Checkbox, input::Input, radio::Radio,
};

use rocketmq_dashboard_common::TopicFailureCode;

use super::*;

impl TopicDialogForm {
    pub(super) fn render_target_choices(
        &self,
        targets: Vec<TopicTargetIdentity>,
        selected: &[bool],
        edit: bool,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let clusters = targets
            .iter()
            .map(|target| target.cluster_name().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        let prefix = if edit { "topic-edit" } else { "topic-create" };
        let mut choices = div().flex().flex_col().gap_2().child(tr("Cluster quick selection"));
        let mut cluster_controls = div().flex().flex_wrap().gap_2();
        for (index, cluster) in clusters.into_iter().enumerate() {
            let indices = targets
                .iter()
                .enumerate()
                .filter(|(_, target)| target.cluster_name() == cluster)
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            let checked = indices.iter().all(|index| selected.get(*index) == Some(&true));
            let owner = cx.entity().downgrade();
            cluster_controls = cluster_controls.child(
                div()
                    .id((gpui::SharedString::from(format!("{prefix}-cluster-wrap")), index))
                    .child(
                        Checkbox::new((gpui::SharedString::from(format!("{prefix}-cluster")), index))
                            .debug_selector(move || format!("{prefix}-cluster-{index}"))
                            .label(cluster)
                            .checked(checked)
                            .disabled(!matches!(self.state.submission, TopicSubmissionState::Idle))
                            .on_click(move |checked, _, cx| {
                                let _ = owner.update(cx, |form, cx| {
                                    let selected = match &mut form.inputs {
                                        TopicDialogInputs::Create { selected_targets, .. } if !edit => selected_targets,
                                        TopicDialogInputs::Edit(inputs) if edit => &mut inputs.selected_targets,
                                        _ => return,
                                    };
                                    for index in &indices {
                                        if let Some(value) = selected.get_mut(*index) {
                                            *value = *checked;
                                        }
                                    }
                                    cx.notify();
                                });
                            }),
                    ),
            );
        }
        choices = choices.child(cluster_controls).child(tr_format!(
            "Exact Broker targets (%{count} selected)",
            count = selected.iter().filter(|value| **value).count(),
        ));
        for (index, target) in targets.into_iter().enumerate() {
            let owner = cx.entity().downgrade();
            let version = match &self.state.kind {
                TopicDialogKind::Edit(draft) => draft.targets.get(index).map_or(String::new(), |target| {
                    tr_format!(
                        " · version %{version}",
                        version = crate::components::figures::version(target.version),
                    )
                }),
                _ => String::new(),
            };
            choices = choices.child(
                div()
                    .id((gpui::SharedString::from(format!("{prefix}-target-wrap")), index))
                    .child(
                        Checkbox::new((gpui::SharedString::from(format!("{prefix}-target")), index))
                            .debug_selector(move || format!("{prefix}-target-{index}"))
                            .label(format!(
                                "{} / {} / {}{}",
                                target.cluster_name(),
                                target.broker_name(),
                                target.broker_address(),
                                version,
                            ))
                            .checked(selected.get(index) == Some(&true))
                            .disabled(!matches!(self.state.submission, TopicSubmissionState::Idle))
                            .on_click(move |checked, _, cx| {
                                let _ = owner.update(cx, |form, cx| {
                                    let selected = match &mut form.inputs {
                                        TopicDialogInputs::Create { selected_targets, .. } if !edit => selected_targets,
                                        TopicDialogInputs::Edit(inputs) if edit => &mut inputs.selected_targets,
                                        _ => return,
                                    };
                                    if let Some(value) = selected.get_mut(index) {
                                        *value = *checked;
                                    }
                                    cx.notify();
                                });
                            }),
                    ),
            );
        }
        choices
    }
}

impl Render for TopicDialogForm {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let fields = match &self.inputs {
            TopicDialogInputs::Create {
                topic,
                read_queues,
                write_queues,
                selected_targets,
                permission,
                message_type,
                ordered,
            } => {
                let target_controls = if let TopicDialogKind::Create(draft) = &self.state.kind {
                    self.render_target_choices(draft.targets.clone(), selected_targets, false, cx)
                } else {
                    div()
                };
                let permission_controls = [
                    (4, tr("Read only")),
                    (5, tr("Read + inherit")),
                    (3, tr("Write + inherit")),
                    (2, tr("Write only")),
                    (6, tr("Read + write")),
                    (7, tr("Read + write + inherit")),
                ]
                .into_iter()
                .map(|(bits, label)| {
                    let owner = cx.entity().downgrade();
                    let option = TopicPermission::parse(bits).ok();
                    Radio::new(("topic-create-permission", bits as usize))
                        .label(label)
                        .checked(*permission == option)
                        .on_click(move |checked, _, cx| {
                            if *checked {
                                let _ = owner.update(cx, |form, cx| {
                                    if let TopicDialogInputs::Create { permission, .. } = &mut form.inputs {
                                        *permission = option;
                                        cx.notify();
                                    }
                                });
                            }
                        })
                })
                .collect::<Vec<_>>();
                let message_type_controls = [
                    (TopicMessageType::Normal, tr("Normal")),
                    (TopicMessageType::Fifo, tr("FIFO")),
                    (TopicMessageType::Delay, tr("Delay")),
                    (TopicMessageType::Transaction, tr("Transaction")),
                ]
                .into_iter()
                .enumerate()
                .map(|(index, (option, label))| {
                    let owner = cx.entity().downgrade();
                    Radio::new(("topic-create-message-type", index))
                        .label(label)
                        .checked(*message_type == Some(option))
                        .on_click(move |checked, _, cx| {
                            if *checked {
                                let _ = owner.update(cx, |form, cx| {
                                    if let TopicDialogInputs::Create { message_type, .. } = &mut form.inputs {
                                        *message_type = Some(option);
                                        cx.notify();
                                    }
                                });
                            }
                        })
                })
                .collect::<Vec<_>>();
                let unordered = cx.entity().downgrade();
                let ordered_owner = cx.entity().downgrade();
                div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(
                        div()
                            .id("topic-create-name")
                            .debug_selector(|| "topic-create-name".into())
                            .child(Input::new(topic)),
                    )
                    .child(div().id("topic-create-read-queues").child(Input::new(read_queues)))
                    .child(div().id("topic-create-write-queues").child(Input::new(write_queues)))
                    .child(div().text_sm().child(tr("Exact Broker targets")))
                    .child(target_controls)
                    .child(div().text_sm().child(tr("Permission")))
                    .child(div().id("topic-create-permissions").children(permission_controls))
                    .child(div().text_sm().child(tr("Message type")))
                    .child(div().id("topic-create-message-types").children(message_type_controls))
                    .child(div().text_sm().child(tr("Ordering")))
                    .child(
                        Radio::new("topic-create-unordered")
                            .label(tr("Unordered"))
                            .checked(*ordered == Some(false))
                            .on_click(move |checked, _, cx| {
                                if *checked {
                                    let _ = unordered.update(cx, |form, cx| {
                                        if let TopicDialogInputs::Create { ordered, .. } = &mut form.inputs {
                                            *ordered = Some(false);
                                            cx.notify();
                                        }
                                    });
                                }
                            }),
                    )
                    .child(
                        Radio::new("topic-create-ordered")
                            .label(tr("Ordered"))
                            .checked(*ordered == Some(true))
                            .on_click(move |checked, _, cx| {
                                if *checked {
                                    let _ = ordered_owner.update(cx, |form, cx| {
                                        if let TopicDialogInputs::Create { ordered, .. } = &mut form.inputs {
                                            *ordered = Some(true);
                                            cx.notify();
                                        }
                                    });
                                }
                            }),
                    )
            }
            TopicDialogInputs::Edit(inputs) => self.render_edit_fields(inputs, cx),
            TopicDialogInputs::Send { key, tag, body } => {
                let owner = cx.entity().downgrade();
                let trace_enabled = matches!(&self.state.kind, TopicDialogKind::Send(draft) if draft.trace_enabled);
                div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(div().id("topic-send-key").child(Input::new(key)))
                    .child(div().id("topic-send-tag").child(Input::new(tag)))
                    .child(div().id("topic-send-body").child(Input::new(body)))
                    .child(
                        div().id("topic-send-trace-control").child(
                            Checkbox::new("topic-send-trace")
                                .debug_selector(|| "topic-send-trace".into())
                                .label(tr("Enable producer Trace"))
                                .checked(trace_enabled)
                                .disabled(!matches!(self.state.submission, TopicSubmissionState::Idle))
                                .on_click(move |checked, _, cx| {
                                    let _ = owner.update(cx, |form, cx| {
                                        if let TopicDialogKind::Send(draft) = &mut form.state.kind {
                                            draft.trace_enabled = *checked;
                                            cx.notify();
                                        }
                                    });
                                }),
                        ),
                    )
            }
            TopicDialogInputs::Reset {
                timestamp,
                selected_cluster,
            } => div()
                .flex()
                .flex_col()
                .gap_2()
                .child(self.render_offset_target(selected_cluster.as_deref(), cx))
                .child(
                    div()
                        .mt_1()
                        .text_sm()
                        .text_color(cx.theme().muted_foreground)
                        .child(tr("Reset to (UTC, YYYY-MM-DD HH:MM:SS or milliseconds)")),
                )
                .child(
                    div()
                        .id("topic-reset-timestamp")
                        .debug_selector(|| "topic-reset-timestamp".into())
                        .child(
                            Input::new(timestamp)
                                .disabled(!matches!(self.state.submission, TopicSubmissionState::Idle)),
                        ),
                ),
            TopicDialogInputs::DeleteTopic { confirmation } => {
                div().child(div().id("topic-delete-confirmation").child(Input::new(confirmation)))
            }
            TopicDialogInputs::OffsetConfirmation { selected_cluster } => {
                self.render_offset_target(selected_cluster.as_deref(), cx)
            }
            TopicDialogInputs::Confirmation => div(),
        };
        let submission_summary = self.submission_summary();
        let edit_completed = matches!(self.state.submission, TopicSubmissionState::FieldsCompleted { .. });
        let conflict_actions = matches!(&self.state.submission, TopicSubmissionState::FieldsCompleted { result, .. } if !result.edit.conflicts.is_empty()).then(|| {
            let adopt = cx.entity().downgrade();
            let keep = cx.entity().downgrade();
            div()
                .flex()
                .gap_2()
                .child(
                    Button::new("topic-edit-adopt-authoritative")
                        .label(tr("Adopt authoritative"))
                        .debug_selector(|| "topic-edit-adopt-authoritative".into())
                        .outline()
                        .on_click(move |_, window, cx| {
                            let _ = adopt.update(cx, |form, cx| form.resolve_conflict(true, window, cx));
                        }),
                )
                .child(
                    Button::new("topic-edit-keep-submitted")
                        .label(tr("Keep submitted values"))
                        .debug_selector(|| "topic-edit-keep-submitted".into())
                        .outline()
                        .on_click(move |_, window, cx| {
                            let _ = keep.update(cx, |form, cx| form.resolve_conflict(false, window, cx));
                        }),
                )
        });
        let body = div()
            .w_full()
            .flex()
            .flex_col()
            .gap_3()
            .child(
                div()
                    .text_sm()
                    .text_color(cx.theme().muted_foreground)
                    .child(self.description()),
            )
            // Keep the draft entities alive while a completed edit presents
            // its result and conflict choices within the dialog viewport.
            .when(!edit_completed, |this| this.child(fields))
            .when_some(submission_summary, |this, summary| {
                this.child(crate::components::states::notice(self.submission_tone(), summary, cx))
            })
            .children(self.offset_outcome().map(|outcome| {
                let mut targets = outcome.targets.iter().collect::<Vec<_>>();
                targets.sort_by_key(|target| queue_order(&target.target));
                div()
                    .debug_selector(|| "topic-offset-outcome".into())
                    .children(targets.into_iter().map(|target| {
                        let result = match target.failure {
                            _ if target.applied => StepResult::Applied,
                            None | Some(TopicFailureCode::Unconfirmed) => StepResult::Unconfirmed,
                            Some(_) => StepResult::NotApplied,
                        };
                        let reason = target.failure.map(|code| topic_failure_code_label(code).to_owned());
                        step(target.target.clone(), result, reason, cx)
                    }))
            }))
            .when_some(conflict_actions, |this, actions| this.child(actions))
            .when_some(self.status.as_ref(), |this, status| {
                this.child(div().text_sm().child(status.display()))
            });
        div()
            .id("topic-dialog-form")
            .track_focus(&self.focus)
            .w_full()
            // The native dialog starts one tenth of the viewport down. Leave room for its title and confirmation buttons.
            .max_h((window.viewport_size().height * 0.9 - gpui::px(200.)).max(gpui::px(120.)))
            .overflow_y_scroll()
            .child(body)
    }
}

pub(super) fn format_outcome(prefix: &str, outcome: &TopicMutationReport) -> String {
    let targets = outcome
        .targets
        .iter()
        .map(|target| {
            tr_format!(
                "%{target}: stage=%{stage}, code=%{code}, retryable=%{retryable}",
                target = target.target,
                stage = topic_failure_stage_label(target.stage),
                code = target.failure.map_or(tr("applied"), topic_failure_code_label),
                retryable = target.retryable,
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    tr_format!(
        "%{prefix}: %{applied} applied, %{failed} failed. %{targets}",
        prefix = prefix,
        applied = outcome.applied_count(),
        failed = outcome.failed_count(),
        targets = targets,
    )
}

/// Puts "queue 10" after "queue 9".
fn queue_order(target: &str) -> (&str, u32) {
    let name = target.trim_end_matches(|character: char| character.is_ascii_digit());
    (name, target[name.len()..].parse().unwrap_or_default())
}
