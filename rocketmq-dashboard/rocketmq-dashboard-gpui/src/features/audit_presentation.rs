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

//! Exhaustive labels for the existing bounded Audit contract.

use gpui::{App, Div};
use rocketmq_dashboard_common::{
    AuditAction, AuditConsumerField, AuditOutcome, AuditTopicField, EnvironmentId, OperationActor, OperationResource,
};

use crate::{
    components::status_badge::{self, BadgeTone},
    i18n::{tr, tr_format},
    services::AppServices,
};

pub(super) const ACTIONS: [AuditAction; 25] = [
    AuditAction::ConfigurationSaved,
    AuditAction::MonitorSaved,
    AuditAction::MonitorDeleted,
    AuditAction::TopicCreated,
    AuditAction::TopicUpdated,
    AuditAction::TopicDeleted,
    AuditAction::TopicBrokerDeleted,
    AuditAction::TopicMessageSent,
    AuditAction::ConsumerOffsetReset,
    AuditAction::ConsumerBacklogSkipped,
    AuditAction::ConsumerCreated,
    AuditAction::ConsumerUpdated,
    AuditAction::ConsumerDeleted,
    AuditAction::BrokerUpdated,
    AuditAction::MessageConsumed,
    AuditAction::DlqResent,
    AuditAction::AclUserCreated,
    AuditAction::AclUserUpdated,
    AuditAction::AclUserDeleted,
    AuditAction::AclPolicyCreated,
    AuditAction::AclPolicyUpdated,
    AuditAction::AclPolicyDeleted,
    AuditAction::LocalLogin,
    AuditAction::LocalLogout,
    AuditAction::SessionRevokeAll,
];

pub(super) const OUTCOMES: [AuditOutcome; 5] = [
    AuditOutcome::Succeeded,
    AuditOutcome::Rejected,
    AuditOutcome::Partial,
    AuditOutcome::Failed,
    AuditOutcome::Unknown,
];

pub(super) fn action_key(action: AuditAction) -> &'static str {
    match action {
        AuditAction::ConfigurationSaved => "Settings saved",
        AuditAction::MonitorSaved => "Monitor rule saved",
        AuditAction::MonitorDeleted => "Monitor rule deleted",
        AuditAction::TopicCreated => "Topic created",
        AuditAction::TopicUpdated => "Topic updated",
        AuditAction::TopicDeleted => "Topic deleted",
        AuditAction::TopicBrokerDeleted => "Topic Broker target deleted",
        AuditAction::TopicMessageSent => "Topic message sent",
        AuditAction::ConsumerOffsetReset => "Consumer offsets reset",
        AuditAction::ConsumerBacklogSkipped => "Consumer backlog skipped",
        AuditAction::ConsumerCreated => "Consumer created",
        AuditAction::ConsumerUpdated => "Consumer updated",
        AuditAction::ConsumerDeleted => "Consumer deleted",
        AuditAction::BrokerUpdated => "Broker updated",
        AuditAction::MessageConsumed => "Message consumed",
        AuditAction::DlqResent => "DLQ message resent",
        AuditAction::AclUserCreated => "ACL user created",
        AuditAction::AclUserUpdated => "ACL user updated",
        AuditAction::AclUserDeleted => "ACL user deleted",
        AuditAction::AclPolicyCreated => "ACL policy created",
        AuditAction::AclPolicyUpdated => "ACL policy updated",
        AuditAction::AclPolicyDeleted => "ACL policy deleted",
        AuditAction::LocalLogin => "Local sign in",
        AuditAction::LocalLogout => "Local sign out",
        AuditAction::SessionRevokeAll => "Persistent sessions revoked",
    }
}

pub(super) fn outcome_key(outcome: AuditOutcome) -> &'static str {
    match outcome {
        AuditOutcome::Succeeded => "Succeeded",
        AuditOutcome::Rejected => "Rejected",
        AuditOutcome::Partial => "Partial",
        AuditOutcome::Failed => "Failed",
        AuditOutcome::Unknown => "Unknown",
    }
}

fn outcome_tone(outcome: AuditOutcome) -> BadgeTone {
    match outcome {
        AuditOutcome::Succeeded => BadgeTone::Success,
        AuditOutcome::Rejected | AuditOutcome::Failed => BadgeTone::Danger,
        AuditOutcome::Partial | AuditOutcome::Unknown => BadgeTone::Warning,
    }
}

pub(super) fn outcome_badge(outcome: AuditOutcome, cx: &App) -> Div {
    status_badge::dot(tr(outcome_key(outcome)), outcome_tone(outcome), cx)
}

/// The name of an environment with its ID. A deleted environment has only the ID.
pub(super) fn environment_label(services: &AppServices, id: &EnvironmentId) -> String {
    environment_name(services, id).map_or_else(|| id.as_str().to_owned(), |name| format!("{name} ({})", id.as_str()))
}

pub(super) fn environment_name(services: &AppServices, id: &EnvironmentId) -> Option<String> {
    services
        .connection_state()
        .environments?
        .profiles
        .into_iter()
        .find(|profile| &profile.id == id)
        .map(|profile| profile.name)
}

pub(super) fn actor_label(actor: &OperationActor) -> String {
    match actor {
        OperationActor::LocalOperator { username } => tr_format!("Local operator: %{username}", username = username),
        OperationActor::LocalDesktop => tr("Local desktop").into(),
        OperationActor::System => tr("System").into(),
    }
}

pub(super) fn resource_label(resource: &OperationResource) -> String {
    match resource {
        OperationResource::Configuration => tr("Local settings").into(),
        OperationResource::LocalSession => tr("Local session").into(),
        OperationResource::SessionUser(username) => {
            tr_format!("Sessions for username: %{username}", username = username)
        }
        OperationResource::Monitor(id) => tr_format!("Monitor rule: %{id}", id = id),
        OperationResource::Topic(id) => tr_format!("Topic: %{id}", id = id),
        OperationResource::ConsumerGroup(id) => tr_format!("Consumer group: %{id}", id = id),
        OperationResource::Broker(id) => tr_format!("Broker: %{id}", id = id),
        OperationResource::Message(id) => tr_format!("Message: %{id}", id = id),
        OperationResource::AclSubject(id) => tr_format!("ACL subject: %{id}", id = id),
    }
}

pub(super) fn topic_field_label(field: AuditTopicField) -> &'static str {
    match field {
        AuditTopicField::ReadQueueCount => tr("Read queue count"),
        AuditTopicField::WriteQueueCount => tr("Write queue count"),
        AuditTopicField::Permission => tr("Permission"),
        AuditTopicField::Ordered => tr("Ordered"),
        AuditTopicField::MessageType => tr("Message type"),
    }
}

pub(super) fn consumer_field_label(field: AuditConsumerField) -> &'static str {
    match field {
        AuditConsumerField::RetryMaxTimes => tr("Maximum retries"),
        AuditConsumerField::RetryQueueNums => tr("Retry queue count"),
        AuditConsumerField::ConsumeTimeoutMinutes => tr("Consume timeout (minutes)"),
        AuditConsumerField::ConsumeEnable => tr("Consume enabled"),
        AuditConsumerField::ConsumeFromMinEnable => tr("Consume from minimum"),
        AuditConsumerField::ConsumeBroadcastEnable => tr("Broadcast consume"),
        AuditConsumerField::ConsumeMessageOrderly => tr("Orderly consume"),
        AuditConsumerField::BrokerId => "Broker ID",
        AuditConsumerField::WhichBrokerWhenConsumeSlowly => tr("Slow consumer Broker ID"),
    }
}

pub(super) fn timestamp(value: u64) -> String {
    i64::try_from(value)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S%.3f UTC").to_string())
        .unwrap_or_else(|| tr("Unknown time").into())
}

/// The time without its fraction, for a column that names the time zone.
pub(super) fn seconds(epoch_ms: u64) -> String {
    let time = timestamp(epoch_ms);
    time.split_once('.')
        .map_or_else(|| time.clone(), |(seconds, _)| seconds.to_owned())
}
