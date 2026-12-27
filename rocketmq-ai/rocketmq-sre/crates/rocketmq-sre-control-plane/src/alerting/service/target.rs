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

use rocketmq_sre_contracts::ConsumerLagTarget;

use super::*;

fn invalid() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation(
        "invalid_alert_target",
        "consumer lag requires one unambiguous group/topic pair",
    )
}

fn lag(symptom: &str) -> bool {
    matches!(
        symptom,
        "consumer_lag" | "consumerlag" | "consumerlaghigh" | "consumer_lag_high"
    )
}

// Validate every supplied alias before filtering the labels for persistence.
fn check_labels(
    target: ConsumerLagTarget<'_>,
    labels: &BTreeMap<String, String>,
) -> Result<(), ControlPlaneRequestFailure> {
    if labels.get("consumer_group").is_some_and(|g| g != target.group())
        || labels.get("topic").is_some_and(|t| t != target.topic())
        || ["resource_key", "rocketmq_resource_key"]
            .iter()
            .filter_map(|k| labels.get(*k))
            .any(|key| ConsumerLagTarget::parse(key) != Some(target))
    {
        return Err(invalid());
    }
    for key in ["resource_kind", "rocketmq_resource_kind"] {
        if let Some(value) = labels.get(key)
            && parse_resource_kind(value)? != ResourceKind::ConsumerGroup
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn alertmanager(
    webhook: &AlertmanagerWebhook,
    alert: &AlertmanagerAlert,
    labels: &BTreeMap<String, String>,
    symptom: &str,
) -> Result<(ResourceKind, String), ControlPlaneRequestFailure> {
    let explicit_kind = labels
        .get("rocketmq_resource_kind")
        .or_else(|| labels.get("resource_kind"))
        .map(|value| parse_resource_kind(value))
        .transpose()?;
    let kind = explicit_kind
        .or_else(|| infer_resource_kind(labels))
        .unwrap_or(ResourceKind::Cluster);
    let explicit_key = labels
        .get("rocketmq_resource_key")
        .or_else(|| labels.get("resource_key"));
    // Extra group/topic labels are context for other resource families.
    // Only a lag symptom or an existing typed pair grants pair semantics.
    if lag(symptom) || (kind == ResourceKind::ConsumerGroup && explicit_key.is_some_and(|key| key.contains('/'))) {
        if explicit_kind.is_none()
            && !matches!(
                kind,
                ResourceKind::ConsumerGroup | ResourceKind::Topic | ResourceKind::Cluster
            )
        {
            return Err(invalid());
        }
        let target = match explicit_key {
            Some(key) => ConsumerLagTarget::parse(key),
            None => ConsumerLagTarget::new(
                labels.get("consumer_group").ok_or_else(invalid)?,
                labels.get("topic").ok_or_else(invalid)?,
            ),
        }
        .ok_or_else(invalid)?;
        check_labels(target, &webhook.common_labels)?;
        check_labels(target, &alert.labels)?;
        return Ok((ResourceKind::ConsumerGroup, target.key()));
    }
    let key = explicit_key
        .or_else(|| inferred_resource_key(kind, labels))
        .cloned()
        .unwrap_or_else(|| webhook.cluster_id.to_string());
    Ok((kind, key))
}

pub(super) fn validate_integration(
    request: &IntegrationEventRequest,
    symptom: &str,
) -> Result<(), ControlPlaneRequestFailure> {
    if lag(symptom) || (request.resource_kind == ResourceKind::ConsumerGroup && request.resource_key.contains('/')) {
        if request.resource_kind != ResourceKind::ConsumerGroup {
            return Err(invalid());
        }
        let target = ConsumerLagTarget::parse(&request.resource_key).ok_or_else(invalid)?;
        check_labels(target, &request.labels)?;
    }
    Ok(())
}
