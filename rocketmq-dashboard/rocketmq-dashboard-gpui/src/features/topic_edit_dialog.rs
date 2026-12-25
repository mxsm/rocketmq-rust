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

//! Full-field edit drafts and explicit conflict rebasing.

use super::*;
use crate::{
    features::topics::{message_type_label, permission_label},
    i18n::tr,
};
use rocketmq_dashboard_common::TopicConfigValues;

pub struct TopicEditDraft {
    pub topic: TopicIdentity,
    pub targets: Vec<TopicConfigTargetView>,
    pub primary_target: TopicTargetIdentity,
    pub baseline: TopicConfigValues,
    /// Fields explicitly retained after a conflict stay intentional even when
    /// the first Broker already has their requested values.
    kept_fields: TopicConfigFieldsPatch,
}

impl TopicEditDraft {
    pub fn new(
        topic: TopicIdentity,
        primary: &TopicConfigTargetView,
        targets: Vec<TopicConfigTargetView>,
    ) -> Option<Self> {
        Some(Self {
            topic,
            baseline: primary.editable_values()?,
            primary_target: primary.target.clone(),
            // A Broker without a version cannot take part in a checked update.
            targets: targets.into_iter().filter(|target| target.version.is_some()).collect(),
            kept_fields: TopicConfigFieldsPatch::default(),
        })
    }
}

impl fmt::Debug for TopicEditDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicEditDraft")
            .field("target_count", &self.targets.len())
            .field("baseline", &self.baseline)
            .finish_non_exhaustive()
    }
}

pub(super) struct TopicEditInputs {
    pub(super) read_queues: Entity<InputState>,
    pub(super) write_queues: Entity<InputState>,
    pub(super) permission: TopicPermission,
    pub(super) ordered: bool,
    pub(super) message_type: TopicMessageType,
    pub(super) selected_targets: Vec<bool>,
}

impl TopicEditInputs {
    pub(super) fn new(draft: &TopicEditDraft, window: &mut Window, cx: &mut Context<TopicDialogForm>) -> Self {
        Self {
            read_queues: text_input(draft.baseline.read_queue_count, "Read queues", window, cx),
            write_queues: text_input(draft.baseline.write_queue_count, "Write queues", window, cx),
            permission: draft.baseline.permission,
            ordered: draft.baseline.ordered,
            message_type: draft.baseline.message_type,
            selected_targets: draft
                .targets
                .iter()
                .map(|target| target.target == draft.primary_target)
                .collect(),
        }
    }

    fn values(&self, cx: &gpui::App) -> Result<TopicConfigValues, UiError> {
        Ok(TopicConfigValues {
            read_queue_count: queue_count(&self.read_queues, cx)?,
            write_queue_count: queue_count(&self.write_queues, cx)?,
            permission: self.permission,
            ordered: self.ordered,
            message_type: self.message_type,
        })
    }
}

pub(super) fn prepare(
    draft: &TopicEditDraft,
    inputs: &TopicEditInputs,
    cx: &gpui::App,
) -> Result<TopicFieldsPatchCommand, UiError> {
    let values = inputs.values(cx)?;
    let changed = values.changes_from(draft.baseline);
    let kept = draft.kept_fields;
    let patch = TopicConfigFieldsPatch {
        read_queue_count: (kept.read_queue_count.is_some() || changed.read_queue_count.is_some())
            .then_some(values.read_queue_count),
        write_queue_count: (kept.write_queue_count.is_some() || changed.write_queue_count.is_some())
            .then_some(values.write_queue_count),
        permission: (kept.permission.is_some() || changed.permission.is_some()).then_some(values.permission),
        ordered: (kept.ordered.is_some() || changed.ordered.is_some()).then_some(values.ordered),
        message_type: (kept.message_type.is_some() || changed.message_type.is_some()).then_some(values.message_type),
    };
    if patch.is_empty() {
        return Err(validation("Change at least one field."));
    }
    let targets = draft
        .targets
        .iter()
        .zip(&inputs.selected_targets)
        .filter(|(_, selected)| **selected)
        .map(|(target, _)| target.clone())
        .collect::<Vec<_>>();
    if targets.is_empty() || targets.iter().any(|target| target.editable_values().is_none()) {
        return Err(validation(NO_TARGET));
    }
    Ok(TopicFieldsPatchCommand {
        topic: draft.topic.clone(),
        targets,
        patch,
    })
}

/// Describes each field of `patch` that differs from the current value of the Broker.
pub(super) fn changes(target: &TopicConfigTargetView, patch: TopicConfigFieldsPatch) -> Vec<String> {
    let Some(current) = target.editable_values() else {
        return Vec::new();
    };
    let next = current.with_patch(patch);
    let order = |ordered| if ordered { tr("Ordered") } else { tr("Unordered") };
    [
        (
            "Read queues",
            current.read_queue_count.to_string(),
            next.read_queue_count.to_string(),
        ),
        (
            "Write queues",
            current.write_queue_count.to_string(),
            next.write_queue_count.to_string(),
        ),
        (
            "Permission",
            permission_label(Some(current.permission)),
            permission_label(Some(next.permission)),
        ),
        (
            "Message type",
            message_type_label(current.message_type).to_owned(),
            message_type_label(next.message_type).to_owned(),
        ),
        (
            "Ordering",
            order(current.ordered).to_owned(),
            order(next.ordered).to_owned(),
        ),
    ]
    .into_iter()
    .filter(|(_, from, to)| from != to)
    .map(|(label, from, to)| format!("{}: {from} → {to}", tr(label)))
    .collect()
}

impl TopicDialogForm {
    pub(super) fn resolve_conflict(&mut self, adopt_authoritative: bool, window: &mut Window, cx: &mut Context<Self>) {
        let TopicSubmissionState::FieldsCompleted {
            result,
            submitted_patch,
        } = &self.state.submission
        else {
            return;
        };
        let Some(primary) = result.edit.conflicts.first() else {
            return;
        };
        let Some(baseline) = primary.editable_values() else {
            return;
        };
        let desired = if adopt_authoritative {
            baseline
        } else {
            baseline.with_patch(*submitted_patch)
        };
        let kept_fields = if adopt_authoritative {
            TopicConfigFieldsPatch::default()
        } else {
            *submitted_patch
        };
        let previous = result.edit.outcome.clone();
        let targets = result.edit.conflicts.clone();
        let primary_target = primary.target.clone();
        if let TopicDialogKind::Edit(draft) = &mut self.state.kind {
            draft.targets = targets;
            draft.primary_target = primary_target;
            draft.baseline = baseline;
            draft.kept_fields = kept_fields;
        }
        if let TopicDialogInputs::Edit(inputs) = &mut self.inputs {
            inputs.read_queues.update(cx, |input, cx| {
                input.set_value(desired.read_queue_count.to_string(), window, cx)
            });
            inputs.write_queues.update(cx, |input, cx| {
                input.set_value(desired.write_queue_count.to_string(), window, cx)
            });
            inputs.permission = desired.permission;
            inputs.ordered = desired.ordered;
            inputs.message_type = desired.message_type;
            inputs.selected_targets = if let TopicDialogKind::Edit(draft) = &self.state.kind {
                vec![true; draft.targets.len()]
            } else {
                Vec::new()
            };
        }
        self.state.submission = TopicSubmissionState::Idle;
        self.status = Some(TopicFormStatus::ResolvedConflict {
            previous,
            adopted: adopt_authoritative,
        });
        // The button that was pressed is gone.
        window.focus(&self.focus);
        cx.notify();
    }

    #[cfg(test)]
    pub(crate) fn keep_submitted_after_conflict(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.resolve_conflict(false, window, cx);
    }
}
