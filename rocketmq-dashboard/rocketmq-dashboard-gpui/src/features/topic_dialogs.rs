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

//! Bounded Topic dialog/form state. UI code owns at most one of these states
//! and never stores message bodies outside the active Send draft.

#[path = "topic_edit_dialog.rs"]
mod edit;
#[path = "topic_dialog_render.rs"]
mod render;
use crate::i18n::{Message, tr, tr_format};
pub use edit::TopicEditDraft;
use edit::TopicEditInputs;

use std::fmt;

use gpui::{AppContext as _, Context, Entity, FocusHandle, Window};
use gpui_component::input::InputState;
use rocketmq_dashboard_common::{
    TopicConfigFieldsPatch, TopicConfigTargetView, TopicFailureCode, TopicIdentity, TopicMessageType,
    TopicMutationKind, TopicMutationReport, TopicPermission, TopicTargetIdentity,
};

use crate::{
    components::{
        form_dialog::{CommandForm, single_line},
        states::NoticeTone,
    },
    services::topics::{
        TopicCreateCommand, TopicDeleteBrokerCommand, TopicDeleteCommand, TopicFieldsPatchCommand,
        TopicFieldsPatchResult, TopicMutationResult, TopicOffsetCommand, TopicSendCommand,
    },
    state::{UiError, UiErrorCode},
};

pub struct TopicCreateDraft {
    pub topic_name: String,
    pub targets: Vec<TopicTargetIdentity>,
    pub read_queue_count: u32,
    pub write_queue_count: u32,
    pub permission: Option<TopicPermission>,
    pub ordered: Option<bool>,
    pub message_type: Option<TopicMessageType>,
    pub catalog_epoch: u64,
}

impl fmt::Debug for TopicCreateDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicCreateDraft")
            .field("has_topic_name", &!self.topic_name.is_empty())
            .field("target_count", &self.targets.len())
            .field("read_queue_count", &self.read_queue_count)
            .field("write_queue_count", &self.write_queue_count)
            .field("permission_available", &self.permission.is_some())
            .field("ordered_selected", &self.ordered.is_some())
            .field("message_type", &self.message_type)
            .field("catalog_epoch", &self.catalog_epoch)
            .finish()
    }
}

pub struct TopicSendDraft {
    pub topic: TopicIdentity,
    pub key: String,
    pub tag: String,
    body: String,
    pub trace_enabled: bool,
}

impl TopicSendDraft {
    pub fn new(topic: TopicIdentity) -> Self {
        Self {
            topic,
            key: String::new(),
            tag: String::new(),
            body: String::new(),
            trace_enabled: false,
        }
    }

    #[cfg(test)]
    pub fn set_body(&mut self, value: String) {
        self.body.clear();
        self.body = value;
    }

    #[cfg(test)]
    pub fn take_body(&mut self) -> String {
        std::mem::take(&mut self.body)
    }

    #[cfg(test)]
    pub fn body_is_empty(&self) -> bool {
        self.body.is_empty()
    }
}

impl fmt::Debug for TopicSendDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicSendDraft")
            .field("has_key", &!self.key.is_empty())
            .field("has_tag", &!self.tag.is_empty())
            .field("body_length", &self.body.len())
            .field("trace_enabled", &self.trace_enabled)
            .finish_non_exhaustive()
    }
}

impl Drop for TopicSendDraft {
    fn drop(&mut self) {
        self.body.clear();
    }
}

pub enum TopicDialogKind {
    Create(TopicCreateDraft),
    Edit(TopicEditDraft),
    DeleteTopic {
        topic: TopicIdentity,
        clusters: Vec<String>,
    },
    DeleteBroker {
        topic: TopicIdentity,
        target: TopicTargetIdentity,
    },
    Send(TopicSendDraft),
    ResetOffset {
        topic: TopicIdentity,
        consumer_group: String,
        clusters: Vec<String>,
        timestamp: u64,
        force: bool,
    },
    SkipAccumulated {
        topic: TopicIdentity,
        consumer_group: String,
        clusters: Vec<String>,
    },
}

impl fmt::Debug for TopicDialogKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Create(_) => "Create",
            Self::Edit(_) => "Edit",
            Self::DeleteTopic { .. } => "DeleteTopic",
            Self::DeleteBroker { .. } => "DeleteBroker",
            Self::Send(_) => "Send",
            Self::ResetOffset { .. } => "ResetOffset",
            Self::SkipAccumulated { .. } => "SkipAccumulated",
        };
        formatter
            .debug_struct("TopicDialogKind")
            .field("kind", &name)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TopicSubmitToken {
    revision: u64,
    epoch: u64,
}

#[derive(Debug)]
pub enum TopicSubmissionState {
    Idle,
    Submitting(TopicSubmitToken),
    /// The report is missing for a sent message.
    Succeeded(Option<TopicMutationReport>),
    PartiallySucceeded(TopicMutationResult),
    AppliedReloadFailed(TopicMutationResult),
    Rejected(TopicMutationResult),
    FieldsCompleted {
        result: TopicFieldsPatchResult,
        submitted_patch: TopicConfigFieldsPatch,
    },
    Failed(UiError),
}

pub struct TopicDialogState {
    pub kind: TopicDialogKind,
    pub submission: TopicSubmissionState,
    next_epoch: u64,
}

impl TopicDialogState {
    pub fn new(kind: TopicDialogKind) -> Self {
        Self {
            kind,
            submission: TopicSubmissionState::Idle,
            next_epoch: 0,
        }
    }

    pub fn begin_submit(&mut self, revision: u64) -> Option<TopicSubmitToken> {
        if !matches!(self.submission, TopicSubmissionState::Idle) {
            return None;
        }
        self.next_epoch = self.next_epoch.checked_add(1)?;
        let token = TopicSubmitToken {
            revision,
            epoch: self.next_epoch,
        };
        self.submission = TopicSubmissionState::Submitting(token);
        Some(token)
    }

    pub fn accepts(&self, token: TopicSubmitToken, revision: u64) -> bool {
        revision == token.revision
            && matches!(self.submission, TopicSubmissionState::Submitting(current) if current == token)
    }

    pub fn fail(&mut self, token: TopicSubmitToken, revision: u64, error: UiError) -> bool {
        if !self.accepts(token, revision) {
            return false;
        }
        self.submission = TopicSubmissionState::Failed(error);
        true
    }

    #[cfg(test)]
    pub fn invalidate(&mut self) {
        self.next_epoch = self.next_epoch.saturating_add(1);
        if matches!(self.submission, TopicSubmissionState::Submitting(_)) {
            self.submission = TopicSubmissionState::Idle;
        }
    }
}

pub enum PreparedTopicCommand {
    Create(TopicCreateCommand),
    Edit(TopicFieldsPatchCommand),
    DeleteTopic(TopicDeleteCommand),
    DeleteBroker(TopicDeleteBrokerCommand),
    Send(TopicSendCommand),
    Reset(TopicOffsetCommand),
    Skip(TopicOffsetCommand),
}

enum TopicDialogInputs {
    Create {
        topic: Entity<InputState>,
        read_queues: Entity<InputState>,
        write_queues: Entity<InputState>,
        selected_targets: Vec<bool>,
        permission: Option<TopicPermission>,
        message_type: Option<TopicMessageType>,
        ordered: Option<bool>,
    },
    Edit(TopicEditInputs),
    Send {
        key: Entity<InputState>,
        tag: Entity<InputState>,
        body: Entity<InputState>,
    },
    Reset {
        timestamp: Entity<InputState>,
        selected_cluster: Option<String>,
    },
    DeleteTopic {
        confirmation: Entity<InputState>,
    },
    OffsetConfirmation {
        selected_cluster: Option<String>,
    },
    Confirmation,
}

/// What an unsent form tells about its last attempt.
enum TopicFormStatus {
    /// The input was refused before anything was sent.
    Invalid(Message),
    ResolvedConflict {
        previous: TopicMutationReport,
        adopted: bool,
    },
}

pub struct TopicDialogForm {
    pub state: TopicDialogState,
    inputs: TopicDialogInputs,
    status: Option<TopicFormStatus>,
    /// Takes the focus when a submission disables the focused control, so that Esc still closes the dialog.
    focus: FocusHandle,
}

impl TopicDialogForm {
    pub fn new(kind: TopicDialogKind, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let inputs = match &kind {
            TopicDialogKind::Create(draft) => TopicDialogInputs::Create {
                topic: text_input("", "Topic name", window, cx),
                read_queues: text_input(draft.read_queue_count, "Read queues", window, cx),
                write_queues: text_input(draft.write_queue_count, "Write queues", window, cx),
                selected_targets: vec![false; draft.targets.len()],
                permission: draft.permission,
                message_type: draft.message_type,
                ordered: draft.ordered,
            },
            TopicDialogKind::Edit(draft) => TopicDialogInputs::Edit(TopicEditInputs::new(draft, window, cx)),
            TopicDialogKind::Send(_) => TopicDialogInputs::Send {
                key: text_input("", "Optional key", window, cx),
                tag: text_input("", "Optional tag", window, cx),
                body: cx.new(|cx| {
                    InputState::new(window, cx)
                        .multi_line(true)
                        .placeholder(crate::i18n::placeholder("Message body", window, cx))
                }),
            },
            TopicDialogKind::ResetOffset {
                clusters, timestamp, ..
            } => TopicDialogInputs::Reset {
                timestamp: text_input(utc_time(*timestamp), "YYYY-MM-DD HH:MM:SS", window, cx),
                selected_cluster: single_cluster(clusters),
            },
            TopicDialogKind::DeleteTopic { .. } => TopicDialogInputs::DeleteTopic {
                confirmation: text_input("", "Type the complete Topic name", window, cx),
            },
            TopicDialogKind::SkipAccumulated { clusters, .. } => TopicDialogInputs::OffsetConfirmation {
                selected_cluster: single_cluster(clusters),
            },
            TopicDialogKind::DeleteBroker { .. } => TopicDialogInputs::Confirmation,
        };
        Self {
            state: TopicDialogState::new(kind),
            inputs,
            status: None,
            focus: cx.focus_handle(),
        }
    }

    pub fn prepare(&self, cx: &gpui::App) -> Result<PreparedTopicCommand, UiError> {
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
                let name = value(topic, cx);
                if name.trim().is_empty() {
                    return Err(validation("Enter a Topic name."));
                }
                let identity = TopicIdentity::parse(name).map_err(|source| {
                    UiError::caused_by("The Topic name is not valid.", UiErrorCode::Validation, false, source)
                })?;
                let targets = draft
                    .targets
                    .iter()
                    .zip(selected_targets)
                    .filter(|(_, selected)| **selected)
                    .map(|(target, _)| target.clone())
                    .collect::<Vec<_>>();
                if targets.is_empty() {
                    return Err(validation(NO_TARGET));
                }
                Ok(PreparedTopicCommand::Create(TopicCreateCommand {
                    topic: identity,
                    targets,
                    read_queue_count: queue_count(read_queues, cx)?,
                    write_queue_count: queue_count(write_queues, cx)?,
                    permission: permission.ok_or_else(|| validation("Select a permission."))?,
                    ordered: ordered.ok_or_else(|| validation("Select whether the Topic is ordered."))?,
                    message_type: message_type.ok_or_else(|| validation("Select a message type."))?,
                }))
            }
            (TopicDialogKind::Edit(draft), TopicDialogInputs::Edit(inputs)) => {
                edit::prepare(draft, inputs, cx).map(PreparedTopicCommand::Edit)
            }
            (TopicDialogKind::DeleteTopic { topic, clusters }, TopicDialogInputs::DeleteTopic { confirmation }) => {
                if value(confirmation, cx) != topic.as_str() {
                    return Err(validation("The typed name does not match the Topic."));
                }
                Ok(PreparedTopicCommand::DeleteTopic(TopicDeleteCommand {
                    topic: topic.clone(),
                    cluster_names: clusters.clone(),
                }))
            }
            (TopicDialogKind::DeleteBroker { topic, target }, TopicDialogInputs::Confirmation) => {
                Ok(PreparedTopicCommand::DeleteBroker(TopicDeleteBrokerCommand {
                    topic: topic.clone(),
                    target: target.clone(),
                }))
            }
            (TopicDialogKind::Send(draft), TopicDialogInputs::Send { key, tag, body }) => TopicSendCommand::new(
                draft.topic.clone(),
                value(key, cx),
                value(tag, cx),
                value(body, cx),
                draft.trace_enabled,
            )
            .map(PreparedTopicCommand::Send),
            (
                TopicDialogKind::ResetOffset {
                    topic,
                    consumer_group,
                    clusters,
                    force,
                    ..
                },
                TopicDialogInputs::Reset {
                    timestamp,
                    selected_cluster,
                },
            ) => Ok(PreparedTopicCommand::Reset(TopicOffsetCommand {
                topic: topic.clone(),
                consumer_group: consumer_group.clone(),
                cluster_name: exact_cluster(clusters, selected_cluster.as_deref())?,
                timestamp: Some(timestamp_value(timestamp, cx)?),
                force: *force,
            })),
            (
                TopicDialogKind::SkipAccumulated {
                    topic,
                    consumer_group,
                    clusters,
                },
                TopicDialogInputs::OffsetConfirmation { selected_cluster },
            ) => Ok(PreparedTopicCommand::Skip(TopicOffsetCommand {
                topic: topic.clone(),
                consumer_group: consumer_group.clone(),
                cluster_name: exact_cluster(clusters, selected_cluster.as_deref())?,
                timestamp: None,
                // A skip only moves offsets forward. Brokers that leave the reset to the admin client
                // ignore a forward move without this flag and still report success.
                force: true,
            })),
            _ => Err(validation("The requested Topic operation is invalid.")),
        }
    }

    pub fn set_invalid(&mut self, reason: impl Into<Message>, cx: &mut Context<Self>) {
        self.status = Some(TopicFormStatus::Invalid(reason.into()));
        cx.notify();
    }

    pub fn clear_sensitive(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let TopicDialogInputs::Send { body, .. } = &self.inputs {
            body.update(cx, |input, cx| input.set_value(String::new(), window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn send_body_is_empty(&self, cx: &gpui::App) -> bool {
        matches!(&self.inputs, TopicDialogInputs::Send { body, .. } if value(body, cx).is_empty())
    }

    #[cfg(test)]
    pub(crate) fn set_create_text(
        &mut self,
        topic: &str,
        read_queues: u32,
        write_queues: u32,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let TopicDialogInputs::Create {
            topic: topic_input,
            read_queues: read_input,
            write_queues: write_input,
            ..
        } = &self.inputs
        {
            let topic = topic.to_owned();
            topic_input.update(cx, |input, cx| input.set_value(topic, window, cx));
            read_input.update(cx, |input, cx| input.set_value(read_queues.to_string(), window, cx));
            write_input.update(cx, |input, cx| input.set_value(write_queues.to_string(), window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn set_create_options(
        &mut self,
        selected_target_indices: &[usize],
        permission_value: u8,
        message_type_value: TopicMessageType,
        ordered_value: bool,
        cx: &mut Context<Self>,
    ) {
        if let TopicDialogInputs::Create {
            selected_targets,
            permission,
            message_type,
            ordered,
            ..
        } = &mut self.inputs
        {
            selected_targets.fill(false);
            for index in selected_target_indices {
                if let Some(selected) = selected_targets.get_mut(*index) {
                    *selected = true;
                }
            }
            *permission = TopicPermission::parse(permission_value.into()).ok();
            *message_type = Some(message_type_value);
            *ordered = Some(ordered_value);
            cx.notify();
        }
    }

    #[cfg(test)]
    pub(crate) fn set_edit_queue_counts(&mut self, read: u32, write: u32, window: &mut Window, cx: &mut Context<Self>) {
        if let TopicDialogInputs::Edit(TopicEditInputs {
            read_queues,
            write_queues,
            ..
        }) = &self.inputs
        {
            read_queues.update(cx, |input, cx| input.set_value(read.to_string(), window, cx));
            write_queues.update(cx, |input, cx| input.set_value(write.to_string(), window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn set_delete_confirmation(&mut self, value: &str, window: &mut Window, cx: &mut Context<Self>) {
        if let TopicDialogInputs::DeleteTopic { confirmation } = &self.inputs {
            let value = value.to_owned();
            confirmation.update(cx, |input, cx| input.set_value(value, window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn set_send_text(
        &mut self,
        key: &str,
        tag: &str,
        body: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let TopicDialogInputs::Send {
            key: key_input,
            tag: tag_input,
            body: body_input,
            ..
        } = &self.inputs
        {
            let key = key.to_owned();
            let tag = tag.to_owned();
            let body = body.to_owned();
            key_input.update(cx, |input, cx| input.set_value(key, window, cx));
            tag_input.update(cx, |input, cx| input.set_value(tag, window, cx));
            body_input.update(cx, |input, cx| input.set_value(body, window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn set_reset_timestamp(&mut self, timestamp: u64, window: &mut Window, cx: &mut Context<Self>) {
        if let TopicDialogInputs::Reset { timestamp: input, .. } = &self.inputs {
            input.update(cx, |input, cx| input.set_value(timestamp.to_string(), window, cx));
        }
    }

    #[cfg(test)]
    pub(crate) fn select_exact_cluster(&mut self, cluster: &str, cx: &mut Context<Self>) {
        let selected = Some(cluster.to_owned());
        match &mut self.inputs {
            TopicDialogInputs::Reset { selected_cluster, .. }
            | TopicDialogInputs::OffsetConfirmation { selected_cluster } => {
                *selected_cluster = selected;
                cx.notify();
            }
            _ => {}
        }
    }

    /// The targets of the last attempt with their results.
    fn report(&self) -> Option<&TopicMutationReport> {
        match &self.state.submission {
            TopicSubmissionState::Succeeded(outcome) => outcome.as_ref(),
            TopicSubmissionState::PartiallySucceeded(result)
            | TopicSubmissionState::AppliedReloadFailed(result)
            | TopicSubmissionState::Rejected(result) => match result {
                TopicMutationResult::Rejected(outcome)
                | TopicMutationResult::Applied { outcome, .. }
                | TopicMutationResult::AppliedReloadFailed { outcome, .. } => Some(outcome),
            },
            TopicSubmissionState::FieldsCompleted { result, .. } => Some(&result.edit.outcome),
            TopicSubmissionState::Idle => match &self.status {
                Some(TopicFormStatus::ResolvedConflict { previous, .. }) => Some(previous),
                Some(TopicFormStatus::Invalid(_)) | None => None,
            },
            TopicSubmissionState::Submitting(_) | TopicSubmissionState::Failed(_) => None,
        }
    }

    fn result_summary(&self) -> Option<(NoticeTone, String)> {
        let reload_error = match &self.state.submission {
            TopicSubmissionState::Idle => {
                return self.status.as_ref().map(|status| match status {
                    TopicFormStatus::Invalid(reason) => (NoticeTone::Danger, reason.to_string()),
                    TopicFormStatus::ResolvedConflict { adopted: true, .. } => (
                        NoticeTone::Info,
                        tr("The form shows the current Broker values. Only the Brokers that refused the change are left. Review every field and apply again.").to_owned(),
                    ),
                    TopicFormStatus::ResolvedConflict { adopted: false, .. } => (
                        NoticeTone::Info,
                        tr("Your changes are kept on top of the current Broker values. Only the Brokers that refused the change are left. Review every field and apply again.").to_owned(),
                    ),
                });
            }
            TopicSubmissionState::Submitting(_) => {
                return Some((
                    NoticeTone::Info,
                    tr("Submitting once; duplicate submission is disabled.").to_owned(),
                ));
            }
            TopicSubmissionState::Failed(error) => {
                return Some((NoticeTone::Danger, error.localized_summary().to_owned()));
            }
            TopicSubmissionState::Succeeded(None) => {
                return Some((
                    NoticeTone::Info,
                    tr("The message was accepted and the body was cleared.").to_owned(),
                ));
            }
            TopicSubmissionState::AppliedReloadFailed(TopicMutationResult::AppliedReloadFailed { error, .. }) => {
                Some(error)
            }
            TopicSubmissionState::FieldsCompleted { result, .. } => result.reload_error.as_ref(),
            TopicSubmissionState::Succeeded(Some(_))
            | TopicSubmissionState::PartiallySucceeded(_)
            | TopicSubmissionState::AppliedReloadFailed(_)
            | TopicSubmissionState::Rejected(_) => None,
        };
        let (tone, mut summary) = report_summary(self.report()?);
        let Some(error) = reload_error else {
            return Some((tone, summary));
        };
        summary.push(' ');
        summary.push_str(&tr_format!(
            "The page could not be refreshed: %{error}",
            error = error.localized_summary(),
        ));
        Some((
            match tone {
                NoticeTone::Info => NoticeTone::Warning,
                other => other,
            },
            summary,
        ))
    }
}

impl CommandForm for TopicDialogForm {
    fn title(&self) -> &'static str {
        match self.state.kind {
            TopicDialogKind::Create(_) => "Create Topic",
            TopicDialogKind::Edit(_) => "Edit Topic",
            TopicDialogKind::DeleteTopic { .. } => "Delete Topic",
            TopicDialogKind::DeleteBroker { .. } => "Delete Topic from Broker",
            TopicDialogKind::Send(_) => "Send message",
            TopicDialogKind::ResetOffset { .. } => "Reset consumer offset",
            TopicDialogKind::SkipAccumulated { .. } => "Skip accumulated messages",
        }
    }

    fn confirm_label(&self) -> &'static str {
        match self.state.kind {
            TopicDialogKind::Create(_) => "Create",
            TopicDialogKind::Edit(_) => "Apply",
            TopicDialogKind::DeleteTopic { .. } | TopicDialogKind::DeleteBroker { .. } => "Delete",
            TopicDialogKind::Send(_) => "Send",
            TopicDialogKind::ResetOffset { .. } => "Reset",
            TopicDialogKind::SkipAccumulated { .. } => "Skip",
        }
    }

    fn is_destructive(&self) -> bool {
        matches!(
            self.state.kind,
            TopicDialogKind::DeleteTopic { .. }
                | TopicDialogKind::DeleteBroker { .. }
                | TopicDialogKind::SkipAccumulated { .. }
        )
    }

    fn is_submitted(&self) -> bool {
        !matches!(self.state.submission, TopicSubmissionState::Idle)
    }

    fn can_close(&self) -> bool {
        !matches!(self.state.submission, TopicSubmissionState::Submitting(_))
    }

    fn focus_handle(&self) -> &FocusHandle {
        &self.focus
    }
}

fn report_summary(report: &TopicMutationReport) -> (NoticeTone, String) {
    let total = report.targets.len();
    let offsets = matches!(
        report.kind,
        TopicMutationKind::ResetOffset | TopicMutationKind::SkipBacklog
    );
    if total > 0 && report.failed_count() == 0 {
        let summary = match report.kind {
            TopicMutationKind::ResetOffset | TopicMutationKind::SkipBacklog => {
                tr_format!("Offsets changed on all %{total} queues.", total = total)
            }
            TopicMutationKind::Create => tr("The Topic was created.").to_owned(),
            TopicMutationKind::Edit => tr("The change was applied everywhere.").to_owned(),
            TopicMutationKind::Send => tr("The message was accepted and the body was cleared.").to_owned(),
            TopicMutationKind::DeleteTopic | TopicMutationKind::DeleteBroker => tr("The Topic was deleted.").to_owned(),
        };
        return (NoticeTone::Info, summary);
    }
    let applied = report.applied_count();
    if applied > 0 {
        let summary = if offsets {
            tr_format!(
                "Offsets changed on %{applied} of %{total} queues. This form does not send the action again.",
                applied = applied,
                total = total,
            )
        } else {
            tr_format!(
                "%{applied} of %{total} targets confirmed the change. This form does not send it to them again.",
                applied = applied,
                total = total,
            )
        };
        return (NoticeTone::Warning, summary);
    }
    let unconfirmed = report
        .targets
        .iter()
        .any(|target| matches!(target.failure, None | Some(TopicFailureCode::Unconfirmed)));
    if unconfirmed {
        (
            NoticeTone::Warning,
            tr("No target confirmed the change, but it may have run. Refresh the page before another attempt.")
                .to_owned(),
        )
    } else {
        (NoticeTone::Danger, tr("Nothing was changed.").to_owned())
    }
}

fn text_input(
    value: impl ToString,
    placeholder: &'static str,
    window: &mut Window,
    cx: &mut Context<TopicDialogForm>,
) -> Entity<InputState> {
    let value = value.to_string();
    let input = cx.new(|cx| {
        InputState::new(window, cx)
            .validate(single_line)
            .placeholder(crate::i18n::placeholder(placeholder, window, cx))
            .default_value(value)
    });
    // The form shows the Broker value next to a changed number.
    cx.observe(&input, |_, _, cx| cx.notify()).detach();
    input
}

fn value(input: &Entity<InputState>, cx: &gpui::App) -> String {
    input.read(cx).value().to_string()
}

fn queue_count(input: &Entity<InputState>, cx: &gpui::App) -> Result<u32, UiError> {
    let count = value(input, cx)
        .parse::<u32>()
        .map_err(|source| UiError::caused_by(QUEUE_RANGE, UiErrorCode::Validation, false, source))?;
    if !(1..=128).contains(&count) {
        return Err(validation(QUEUE_RANGE));
    }
    Ok(count)
}

/// The current time, or the start of the accepted range when the clock is outside of it.
pub(super) fn current_epoch_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .filter(|now| OFFSET_TIME_RANGE.contains(now))
        .unwrap_or(*OFFSET_TIME_RANGE.start())
}

const NO_TARGET: &str = "Select at least one Broker.";
const QUEUE_RANGE: &str = "Enter a number of queues from 1 to 128.";
const TIME_RANGE: &str = "Enter a time between the years 2000 and 2100.";

const OFFSET_TIME_RANGE: std::ops::RangeInclusive<u64> = 946_684_800_000..=4_102_444_800_000;

/// Reads a UTC time or a number of milliseconds since the epoch, between 2000 and 2100.
fn timestamp_value(input: &Entity<InputState>, cx: &gpui::App) -> Result<u64, UiError> {
    let text = value(input, cx);
    let text = text.trim();
    let timestamp = match text.parse::<u64>() {
        Ok(timestamp) => timestamp,
        Err(_) => u64::try_from(super::messages::parse_time(text)?)
            .map_err(|source| UiError::caused_by(TIME_RANGE, UiErrorCode::Validation, false, source))?,
    };
    if !OFFSET_TIME_RANGE.contains(&timestamp) {
        return Err(UiError::new(TIME_RANGE, UiErrorCode::Validation, false));
    }
    Ok(timestamp)
}

/// Writes a time the way [`timestamp_value`] reads it, without fractions of a second.
fn utc_time(timestamp: u64) -> String {
    i64::try_from(timestamp)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || timestamp.to_string(),
            |time| time.format("%Y-%m-%d %H:%M:%S").to_string(),
        )
}

fn single_cluster(clusters: &[String]) -> Option<String> {
    match clusters {
        [cluster] => Some(cluster.clone()),
        _ => None,
    }
}

fn exact_cluster(clusters: &[String], selected: Option<&str>) -> Result<String, UiError> {
    let selected = selected.ok_or_else(|| validation("Select a cluster."))?;
    if clusters.iter().any(|cluster| cluster == selected) {
        Ok(selected.to_owned())
    } else {
        Err(validation("The cluster is no longer in the route of the Topic."))
    }
}

fn validation(reason: &'static str) -> UiError {
    UiError::new(reason, UiErrorCode::Validation, false)
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use gpui::AppContext as _;
    use gpui_component::Root;
    use rocketmq_dashboard_common::TopicFailureStage;

    use crate::state::UiErrorCode;

    use super::*;

    #[gpui::test]
    fn create_form_requires_explicit_options_and_prepares_the_complete_selected_command(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let second = TopicTargetIdentity::parse("cluster-b", "broker-b", "127.0.0.2:10911").expect("target");
        let captured = Rc::new(RefCell::new(None));
        let capture = captured.clone();
        let (_root, cx) = cx.add_window_view(move |window, cx| {
            let form = cx.new(|cx| {
                TopicDialogForm::new(
                    TopicDialogKind::Create(TopicCreateDraft {
                        topic_name: String::new(),
                        targets: vec![
                            TopicTargetIdentity::parse("cluster-a", "broker-a", "127.0.0.1:10911").expect("target"),
                            second,
                        ],
                        read_queue_count: 8,
                        write_queue_count: 8,
                        permission: None,
                        ordered: None,
                        message_type: None,
                        catalog_epoch: 11,
                    }),
                    window,
                    cx,
                )
            });
            capture.replace(Some(form.clone()));
            Root::new(form, window, cx)
        });
        let form = captured.borrow_mut().take().expect("form");
        cx.read(|app| assert!(form.read(app).prepare(app).is_err()));
        cx.update(|window, app| {
            form.update(app, |form, cx| {
                let TopicDialogInputs::Create {
                    topic,
                    read_queues,
                    write_queues,
                    selected_targets,
                    permission,
                    message_type,
                    ordered,
                } = &mut form.inputs
                else {
                    panic!("create inputs");
                };
                topic.update(cx, |input, cx| input.set_value("orders-v2", window, cx));
                read_queues.update(cx, |input, cx| input.set_value("12", window, cx));
                write_queues.update(cx, |input, cx| input.set_value("13", window, cx));
                selected_targets[1] = true;
                *permission = TopicPermission::parse(7).ok();
                *message_type = Some(TopicMessageType::Fifo);
                *ordered = Some(true);
            });
        });
        cx.read(|app| {
            let PreparedTopicCommand::Create(command) = form.read(app).prepare(app).expect("create command") else {
                panic!("create command");
            };
            assert_eq!(command.topic.as_str(), "orders-v2");
            assert_eq!(command.targets.len(), 1);
            assert_eq!(command.targets[0].broker_name(), "broker-b");
            assert_eq!(command.read_queue_count, 12);
            assert_eq!(command.write_queue_count, 13);
            assert_eq!(command.permission.bits(), 7);
            assert!(command.ordered);
            assert_eq!(command.message_type, TopicMessageType::Fifo);
        });
    }

    #[test]
    fn a_summary_never_claims_that_an_unconfirmed_change_did_not_run() {
        let target = |applied, failure| rocketmq_dashboard_common::TopicTargetMutationReport {
            target: "broker-a".into(),
            stage: TopicFailureStage::Mutation,
            applied,
            failure,
            retryable: false,
        };
        let summary = |targets| {
            let (tone, text) = report_summary(&TopicMutationReport {
                topic: TopicIdentity::parse("orders").unwrap(),
                kind: TopicMutationKind::Edit,
                guarantee: rocketmq_dashboard_common::TopicMutationGuarantee::VersionCas,
                targets,
                reload_failed: false,
            });
            assert_eq!(tone == NoticeTone::Info, text == "The change was applied everywhere.");
            text
        };
        let refused = target(false, Some(TopicFailureCode::Conflict));
        let unknown = target(false, Some(TopicFailureCode::Unconfirmed));
        assert_eq!(summary(vec![refused.clone()]), "Nothing was changed.");
        assert!(summary(vec![refused.clone(), unknown]).contains("may have run"));
        assert!(summary(vec![target(true, None), refused]).starts_with("1 of 2 targets"));
        summary(vec![target(true, None)]);
    }

    #[test]
    fn duplicate_submit_is_disabled_and_stale_result_is_rejected() {
        let mut dialog = TopicDialogState::new(TopicDialogKind::Send(TopicSendDraft::new(
            TopicIdentity::parse("orders").expect("topic"),
        )));
        let first = dialog.begin_submit(4).expect("first");
        assert!(dialog.begin_submit(4).is_none());
        dialog.invalidate();
        assert!(!dialog.fail(first, 4, UiError::new("stale", UiErrorCode::Connection, true)));
    }

    #[gpui::test]
    fn edit_conflict_keeps_field_intent_across_divergent_authoritative_targets(cx: &mut gpui::TestAppContext) {
        use rocketmq_dashboard_common::{
            TopicConfigEditReport, TopicConfigTargetView, TopicConfigValues, TopicMutationGuarantee, TopicMutationKind,
        };
        cx.update(gpui_component::init);
        let initial = TopicConfigTargetView {
            target: TopicTargetIdentity::parse("cluster-a", "broker-a", "127.0.0.1:10911").unwrap(),
            version: Some(7),
            read_queue_count: 8,
            write_queue_count: 8,
            permission: TopicPermission::parse(6).ok(),
            ordered: false,
            message_type: TopicMessageType::Normal,
        };
        let latest = TopicConfigTargetView {
            version: Some(9),
            read_queue_count: 12,
            write_queue_count: 13,
            permission: TopicPermission::parse(7).ok(),
            ordered: true,
            message_type: TopicMessageType::Transaction,
            ..initial.clone()
        };
        let second = TopicConfigTargetView {
            target: TopicTargetIdentity::parse("cluster-a", "broker-b", "127.0.0.2:10911").unwrap(),
            version: Some(8),
            ..initial.clone()
        };
        let second_latest = TopicConfigTargetView {
            version: Some(11),
            read_queue_count: 20,
            write_queue_count: 21,
            permission: TopicPermission::parse(4).ok(),
            message_type: TopicMessageType::Delay,
            ..second.clone()
        };
        let captured = Rc::new(RefCell::new(None));
        let capture = captured.clone();
        let (_root, cx) = cx.add_window_view(move |window, cx| {
            let form = cx.new(|cx| {
                TopicDialogForm::new(
                    TopicDialogKind::Edit(
                        TopicEditDraft::new(
                            TopicIdentity::parse("orders").unwrap(),
                            &initial,
                            vec![initial.clone(), second],
                        )
                        .unwrap(),
                    ),
                    window,
                    cx,
                )
            });
            capture.replace(Some(form.clone()));
            Root::new(form, window, cx)
        });
        let form = captured.borrow_mut().take().unwrap();
        cx.update(|window, app| {
            form.update(app, |form, cx| {
                form.set_edit_queue_counts(12, 13, window, cx);
                let TopicDialogInputs::Edit(inputs) = &mut form.inputs else {
                    panic!("edit inputs")
                };
                inputs.permission = TopicPermission::parse(7).unwrap();
                inputs.ordered = true;
                inputs.message_type = TopicMessageType::Transaction;
                inputs.selected_targets.fill(true);
                let PreparedTopicCommand::Edit(command) = form.prepare(cx).unwrap() else {
                    panic!("edit command")
                };
                let submitted_patch = command.patch;
                form.state.submission = TopicSubmissionState::FieldsCompleted {
                    submitted_patch: command.patch,
                    result: TopicFieldsPatchResult {
                        edit: TopicConfigEditReport {
                            outcome: TopicMutationReport {
                                topic: command.topic,
                                kind: TopicMutationKind::Edit,
                                guarantee: TopicMutationGuarantee::VersionCas,
                                targets: Vec::new(),
                                reload_failed: false,
                            },
                            conflicts: vec![latest, second_latest],
                        },
                        configuration: None,
                        inventory: None,
                        reload_error: None,
                        invalidations: Vec::new(),
                    },
                };
                assert!(form.state.begin_submit(7).is_none());
                form.resolve_conflict(false, window, cx);
                let PreparedTopicCommand::Edit(command) = form.prepare(cx).unwrap() else {
                    panic!("edit command")
                };
                assert_eq!(command.targets[0].version, Some(9));
                assert_eq!(command.targets[1].version, Some(11));
                assert_eq!(
                    command.patch, submitted_patch,
                    "the first Broker already has every desired value, but the second still needs the original patch"
                );
                let desired = command.targets[0].editable_values().unwrap().with_patch(command.patch);
                assert_eq!(
                    desired,
                    TopicConfigValues {
                        read_queue_count: 12,
                        write_queue_count: 13,
                        permission: TopicPermission::parse(7).unwrap(),
                        ordered: true,
                        message_type: TopicMessageType::Transaction
                    }
                );
                let second_desired = command.targets[1].editable_values().unwrap().with_patch(command.patch);
                assert_eq!(second_desired, desired);
                form.set_edit_queue_counts(14, 13, window, cx);
                let PreparedTopicCommand::Edit(command) = form.prepare(cx).unwrap() else {
                    panic!("edit command")
                };
                assert_eq!(command.patch.read_queue_count, Some(14));
                assert_eq!(command.patch.permission, submitted_patch.permission);
            })
        });
    }

    #[test]
    fn send_body_is_not_debuggable_and_is_cleared_when_taken_or_closed() {
        let mut draft = TopicSendDraft::new(TopicIdentity::parse("orders").expect("topic"));
        draft.set_body("message-secret-value".into());
        assert!(!format!("{draft:?}").contains("message-secret-value"));
        assert_eq!(draft.take_body(), "message-secret-value");
        assert!(draft.body_is_empty());
    }

    #[gpui::test]
    fn offset_forms_read_a_utc_time_and_always_force_a_skip(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let topic = TopicIdentity::parse("orders").expect("topic");
        let (reset, cx) = cx.add_window_view(|window, cx| {
            let kind = TopicDialogKind::ResetOffset {
                topic: topic.clone(),
                consumer_group: "group-a".into(),
                clusters: vec!["cluster-a".into()],
                timestamp: 1_700_000_000_999,
                force: false,
            };
            TopicDialogForm::new(kind, window, cx)
        });
        let input = cx.read(|app| match &reset.read(app).inputs {
            TopicDialogInputs::Reset { timestamp, .. } => timestamp.clone(),
            _ => panic!("reset form"),
        });
        assert_eq!(cx.read(|app| value(&input, app)), "2023-11-14 22:13:20");
        for (text, expected) in [
            ("2023-11-14 22:13:20", Some(1_700_000_000_000)),
            (" 1700000000123 ", Some(1_700_000_000_123)),
            ("1970-01-01 00:00:00", None),
            ("1700000000", None),
            ("yesterday", None),
        ] {
            cx.update(|window, app| input.update(app, |input, cx| input.set_value(text, window, cx)));
            let command = cx.read(|app| reset.read(app).prepare(app));
            match (command, expected) {
                (Ok(PreparedTopicCommand::Reset(command)), Some(expected)) => {
                    assert_eq!((command.timestamp, command.force), (Some(expected), false), "{text}");
                }
                (Err(_), None) => {}
                _ => panic!("{text}"),
            }
        }
        let skip = cx.update(|window, app| {
            let kind = TopicDialogKind::SkipAccumulated {
                topic,
                consumer_group: "group-a".into(),
                clusters: vec!["cluster-a".into()],
            };
            app.new(|cx| TopicDialogForm::new(kind, window, cx))
        });
        match cx.read(|app| skip.read(app).prepare(app)) {
            Ok(PreparedTopicCommand::Skip(command)) => assert_eq!((command.timestamp, command.force), (None, true)),
            _ => panic!("skip command"),
        }
    }

    #[test]
    fn reset_and_skip_are_distinct_exact_confirmed_intents() {
        let topic = TopicIdentity::parse("orders").expect("topic");
        let reset = TopicDialogKind::ResetOffset {
            topic: topic.clone(),
            consumer_group: "group-a".into(),
            clusters: vec!["cluster-a".into()],
            timestamp: 123,
            force: true,
        };
        let skip = TopicDialogKind::SkipAccumulated {
            topic,
            consumer_group: "group-a".into(),
            clusters: vec!["cluster-a".into()],
        };
        assert!(matches!(reset, TopicDialogKind::ResetOffset { timestamp: 123, .. }));
        assert!(matches!(skip, TopicDialogKind::SkipAccumulated { .. }));
        let clusters = vec!["cluster-a".into(), "cluster-b".into()];
        assert!(exact_cluster(&clusters, None).is_err());
        assert!(exact_cluster(&clusters, Some("cluster-c")).is_err());
        assert_eq!(exact_cluster(&clusters, Some("cluster-b")).expect("exact"), "cluster-b");
    }

    #[test]
    fn partial_and_applied_reload_failed_results_cannot_replay_the_same_command() {
        let topic = TopicIdentity::parse("orders").expect("topic");
        let outcome = TopicMutationReport {
            topic: topic.clone(),
            kind: rocketmq_dashboard_common::TopicMutationKind::DeleteTopic,
            guarantee: rocketmq_dashboard_common::TopicMutationGuarantee::PreflightBestEffort,
            targets: vec![rocketmq_dashboard_common::TopicTargetMutationReport {
                target: "broker-a".into(),
                stage: TopicFailureStage::Mutation,
                applied: true,
                failure: None,
                retryable: false,
            }],
            reload_failed: false,
        };
        let mut dialog = TopicDialogState::new(TopicDialogKind::DeleteTopic {
            topic,
            clusters: vec!["cluster-a".into()],
        });
        dialog.submission = TopicSubmissionState::PartiallySucceeded(TopicMutationResult::Applied {
            outcome: outcome.clone(),
            inventory: None,
            consumers: None,
            invalidations: Vec::new(),
        });
        assert!(dialog.begin_submit(7).is_none());
        dialog.submission = TopicSubmissionState::AppliedReloadFailed(TopicMutationResult::AppliedReloadFailed {
            outcome,
            invalidations: Vec::new(),
            error: UiError::new("reload failed", UiErrorCode::Connection, true),
        });
        assert!(dialog.begin_submit(7).is_none());
    }

    #[test]
    fn reset_and_skip_partial_results_cannot_replay_applied_targets() {
        for (kind, dialog_kind) in [
            (
                rocketmq_dashboard_common::TopicMutationKind::ResetOffset,
                TopicDialogKind::ResetOffset {
                    topic: TopicIdentity::parse("orders").expect("topic"),
                    consumer_group: "group-a".into(),
                    clusters: vec!["cluster-a".into()],
                    timestamp: 0,
                    force: false,
                },
            ),
            (
                rocketmq_dashboard_common::TopicMutationKind::SkipBacklog,
                TopicDialogKind::SkipAccumulated {
                    topic: TopicIdentity::parse("orders").expect("topic"),
                    consumer_group: "group-a".into(),
                    clusters: vec!["cluster-a".into()],
                },
            ),
        ] {
            let outcome = TopicMutationReport {
                topic: TopicIdentity::parse("orders").expect("topic"),
                kind,
                guarantee: rocketmq_dashboard_common::TopicMutationGuarantee::PreflightBestEffort,
                targets: vec![
                    rocketmq_dashboard_common::TopicTargetMutationReport {
                        target: "broker-a / queue 0".into(),
                        stage: TopicFailureStage::Mutation,
                        applied: true,
                        failure: None,
                        retryable: false,
                    },
                    rocketmq_dashboard_common::TopicTargetMutationReport {
                        target: "broker-a / queue 1".into(),
                        stage: TopicFailureStage::Mutation,
                        applied: false,
                        failure: Some(rocketmq_dashboard_common::TopicFailureCode::Unavailable),
                        retryable: true,
                    },
                ],
                reload_failed: false,
            };
            let mut dialog = TopicDialogState::new(dialog_kind);
            dialog.submission = TopicSubmissionState::PartiallySucceeded(TopicMutationResult::Applied {
                outcome,
                inventory: None,
                consumers: None,
                invalidations: Vec::new(),
            });
            assert!(dialog.begin_submit(7).is_none());
        }
    }
}
