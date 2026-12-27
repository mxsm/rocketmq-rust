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

use chrono::DateTime;
use chrono::Utc;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

use crate::ClusterId;
use crate::EvidenceId;
use crate::ExecutionId;
use crate::ResourceQuarantineId;
use crate::TenantId;

/// The exact two identifiers accepted by the consumer lag collector.
/// Borrowed only during routing, without changing any stored Run representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConsumerLagTarget<'a> {
    group: &'a str,
    topic: &'a str,
}

impl<'a> ConsumerLagTarget<'a> {
    /// Validates the two identifiers separately using the canonical collector alphabet.
    #[must_use]
    pub fn new(group: &'a str, topic: &'a str) -> Option<Self> {
        [group, topic]
            .into_iter()
            .all(|value| {
                (1..=255).contains(&value.len())
                    && value
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'%' | b':'))
            })
            .then_some(Self { group, topic })
    }

    /// Parses the resource key without its kind prefix.
    #[must_use]
    pub fn parse(key: &'a str) -> Option<Self> {
        let (group, topic) = key.split_once('/')?;
        Self::new(group, topic)
    }

    /// Reads an existing typed incident, collector or conversation resource.
    #[must_use]
    pub fn from_resource(resource: &'a str) -> Option<Self> {
        if let Some(value) = resource.strip_prefix("consumer-groups/") {
            let (group, topic) = value.split_once("/lag/")?;
            return Self::new(group, topic);
        }
        Self::parse(
            resource
                .strip_prefix("consumer_group:")
                .or_else(|| resource.strip_prefix("consumer_group/"))
                .or_else(|| resource.strip_prefix("consumer-lag/"))?,
        )
    }

    #[must_use]
    pub const fn group(self) -> &'a str {
        self.group
    }

    #[must_use]
    pub const fn topic(self) -> &'a str {
        self.topic
    }

    #[must_use]
    pub fn key(self) -> String {
        format!("{}/{}", self.group, self.topic)
    }

    #[must_use]
    pub fn resource(self) -> String {
        format!("consumer-lag/{}/{}", self.group, self.topic)
    }
}

#[test]
fn consumer_lag_target_accepts_only_exact_pairs_across_legacy_resources() {
    let target = ConsumerLagTarget::new("billing", "orders").unwrap();
    for resource in [
        "consumer_group:billing/orders",
        "consumer_group/billing/orders",
        "consumer-lag/billing/orders",
        "consumer-groups/billing/lag/orders",
    ] {
        assert_eq!(ConsumerLagTarget::from_resource(resource), Some(target));
    }
    for value in [
        "orders",
        "/orders",
        "billing/",
        "a/b/c",
        "a//b",
        "billing,search/orders",
        "a/b?",
    ] {
        assert_eq!(ConsumerLagTarget::parse(value), None);
    }
    assert!(ConsumerLagTarget::new(&"g".repeat(255), &"t".repeat(255)).is_some());
    assert!(ConsumerLagTarget::new(&"g".repeat(256), "t").is_none());
    assert!(ConsumerLagTarget::new("g", &"t".repeat(256)).is_none());
}

/// Persistent fail-closed resource block independent of a temporary lock.
#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceQuarantine {
    pub id: ResourceQuarantineId,
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub resource_key: String,
    pub action_id: Option<String>,
    pub reason_code: String,
    pub source_execution_id: Option<ExecutionId>,
    #[serde(default)]
    pub evidence_ids: Vec<EvidenceId>,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub cleared_by: Option<String>,
    pub clear_reason: Option<String>,
    #[serde(default)]
    pub clear_evidence_ids: Vec<EvidenceId>,
    pub cleared_at: Option<DateTime<Utc>>,
}

impl ResourceQuarantine {
    /// Returns whether the resource is still blocked.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.cleared_at.is_none()
    }
}
