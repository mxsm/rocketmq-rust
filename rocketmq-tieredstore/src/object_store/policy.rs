// Copyright 2023 The RocketMQ Rust Authors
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

//! Topic decisions for a single immutable object-storage policy generation.

use std::collections::BTreeMap;
use std::fmt;

use rocketmq_model::common::mix_all;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::common::topic::TopicValidator;

use super::{DataScope, Digest};
use crate::dispatcher::TieredTopicFilter;

/// The part of a policy that travels in a queue checkpoint. The epoch orders
/// changes. The digest identifies the rules independently of their history.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub struct PolicyDescriptor {
    pub data_scope: DataScope,
    pub policy_epoch: u64,
    pub policy_sha256: Digest,
}

/// A rule may restrict ordinary reads but cannot grant access to internal topics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum ScopeAction {
    Include,
    ArchiveOnly,
    Exclude,
}

/// Exact, case-sensitive topic names. An optional `*` is the fallback rule.
/// Without a matching rule the record is excluded.
pub type ScopeRules = BTreeMap<String, ScopeAction>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeDecision {
    Include { reason: ScopeReason },
    ArchiveOnly { reason: ScopeReason },
    Exclude { reason: ScopeReason },
}

impl ScopeDecision {
    pub const fn reason(self) -> ScopeReason {
        match self {
            Self::Include { reason } | Self::ArchiveOnly { reason } | Self::Exclude { reason } => reason,
        }
    }

    /// Dispatch and backfill both copy archive-only records.
    pub const fn uploads(self) -> bool {
        match self {
            Self::Include { .. } | Self::ArchiveOnly { .. } => true,
            Self::Exclude { .. } => false,
        }
    }

    /// Ordinary Pull and Query still require the original protocol and ACL
    /// checks, as well as online-readable coverage in the published checkpoint.
    pub const fn allows_read(self) -> bool {
        match self {
            Self::Include { .. } => true,
            Self::ArchiveOnly { .. } | Self::Exclude { .. } => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeReason {
    BlankTopic,
    User,
    Retry,
    DeadLetter,
    Transaction,
    Timer,
    Pop,
    Broker,
    Cluster,
    Lmq,
    System,
    RuleInclude,
    RuleArchive,
    RuleExclude,
    NoRule,
}

impl ScopeReason {
    /// Stable audit codes. A dynamic system topic uses the same code as an
    /// unrecognized internal topic, without including any part of its name.
    pub const fn code(self) -> &'static str {
        match self {
            Self::BlankTopic => "BLANK_TOPIC",
            Self::User => "USER",
            Self::Retry => "RETRY",
            Self::DeadLetter => "DLQ",
            Self::Transaction => "TRANSACTION",
            Self::Timer => "TIMER",
            Self::Pop => "POP",
            Self::Broker => "BROKER",
            Self::Cluster => "CLUSTER",
            Self::Lmq => "LMQ",
            Self::System => "SYSTEM",
            Self::RuleInclude => "RULE_INCLUDE",
            Self::RuleArchive => "RULE_ARCHIVE",
            Self::RuleExclude => "RULE_EXCLUDE",
            Self::NoRule => "NO_RULE",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyError {
    UnexpectedRules,
    InvalidSelector,
    InvalidEpoch,
    EpochExhausted,
    DigestMismatch,
}

impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnexpectedRules => "topic rules require RULE_BASED scope",
            Self::InvalidSelector => "expected a topic name or * as the fallback",
            Self::InvalidEpoch => "policy epoch must be positive",
            Self::EpochExhausted => "policy epoch exhausted",
            Self::DigestMismatch => "configured policy does not match the checkpoint",
        })
    }
}

impl std::error::Error for PolicyError {}

/// A policy for valid dispatch records. The Java filter also consults the
/// Broker's current system-topic registry. That registry is runtime input,
/// independent of the configured rules committed by the policy digest.
#[derive(Clone)]
pub struct TieredDataScopePolicy {
    cluster: String,
    broker: String,
    filter: TieredTopicFilter,
    rules: ScopeRules,
    descriptor: PolicyDescriptor,
}

impl TieredDataScopePolicy {
    /// Start a new queue with the Java-compatible scope at epoch one.
    pub fn new(cluster: impl Into<String>, broker: impl Into<String>) -> Self {
        Self::build(
            cluster.into(),
            broker.into(),
            DataScope::JavaCompatible,
            ScopeRules::new(),
        )
    }

    /// Start a new queue in an explicitly selected scope.
    ///
    /// # Errors
    /// Rejects rules outside RULE_BASED and invalid rule selectors.
    pub fn from_scope(
        cluster: impl Into<String>,
        broker: impl Into<String>,
        scope: DataScope,
        rules: ScopeRules,
    ) -> Result<Self, PolicyError> {
        if scope != DataScope::RuleBased && !rules.is_empty() {
            return Err(PolicyError::UnexpectedRules);
        }
        if rules
            .keys()
            .any(|name| name != "*" && !TopicValidator::validate_topic(name).valid())
        {
            return Err(PolicyError::InvalidSelector);
        }
        Ok(Self::build(cluster.into(), broker.into(), scope, rules))
    }

    fn build(cluster: String, broker: String, scope: DataScope, rules: ScopeRules) -> Self {
        let policy_sha256 = policy_hash(&cluster, &broker, scope, &rules);
        Self {
            filter: TieredTopicFilter::new(&cluster, &broker),
            cluster,
            broker,
            rules,
            descriptor: PolicyDescriptor {
                data_scope: scope,
                policy_epoch: 1,
                policy_sha256,
            },
        }
    }

    /// Resume exactly the published generation. To change rules, restore the
    /// old generation first, then use [`Self::with_scope`].
    ///
    /// # Errors
    /// Rejects an invalid epoch or rules and any mismatch between the
    /// configured policy and its checkpoint digest.
    pub fn restore(
        cluster: impl Into<String>,
        broker: impl Into<String>,
        rules: ScopeRules,
        published: &PolicyDescriptor,
    ) -> Result<Self, PolicyError> {
        if published.policy_epoch == 0 {
            return Err(PolicyError::InvalidEpoch);
        }
        let mut policy = Self::from_scope(cluster, broker, published.data_scope, rules)?;
        if policy.descriptor.policy_sha256 != published.policy_sha256 {
            return Err(PolicyError::DigestMismatch);
        }
        policy.descriptor.policy_epoch = published.policy_epoch;
        Ok(policy)
    }

    /// Prepare a successor without changing the active policy. The caller
    /// publishes the new descriptor with the queue's conditional checkpoint.
    /// Reapplying identical rules preserves both the epoch and digest.
    ///
    /// # Errors
    /// Rejects invalid rules and any change that would overflow the epoch.
    pub fn with_scope(&self, scope: DataScope, rules: ScopeRules) -> Result<Self, PolicyError> {
        let mut next = Self::from_scope(&self.cluster, &self.broker, scope, rules)?;
        let epoch = self.descriptor.policy_epoch;
        next.descriptor.policy_epoch = if scope == self.descriptor.data_scope && self.rules == next.rules {
            epoch
        } else {
            epoch.checked_add(1).ok_or(PolicyError::EpochExhausted)?
        };
        Ok(next)
    }

    pub fn descriptor(&self) -> PolicyDescriptor {
        self.descriptor.clone()
    }

    /// The same decision applies to live dispatch and historical backfill.
    /// LMQ stays archive-only until a dedicated LMQ read route is available.
    pub fn decide(&self, topic: &str) -> ScopeDecision {
        use ScopeDecision::{ArchiveOnly, Exclude, Include};
        if topic.trim().is_empty() {
            return Exclude {
                reason: ScopeReason::BlankTopic,
            };
        }
        let internal = self.filter.should_skip(topic);
        match self.descriptor.data_scope {
            DataScope::JavaCompatible if internal => Exclude {
                reason: self.internal_reason(topic),
            },
            DataScope::AllMessages if internal => ArchiveOnly {
                reason: self.internal_reason(topic),
            },
            DataScope::JavaCompatible | DataScope::AllMessages => Include {
                reason: public_reason(topic),
            },
            DataScope::RuleBased => match self.rules.get(topic).or_else(|| self.rules.get("*")) {
                None => Exclude {
                    reason: ScopeReason::NoRule,
                },
                Some(ScopeAction::Exclude) => Exclude {
                    reason: ScopeReason::RuleExclude,
                },
                Some(ScopeAction::Include | ScopeAction::ArchiveOnly) if internal => ArchiveOnly {
                    reason: self.internal_reason(topic),
                },
                Some(ScopeAction::ArchiveOnly) => ArchiveOnly {
                    reason: ScopeReason::RuleArchive,
                },
                Some(ScopeAction::Include) => Include {
                    reason: ScopeReason::RuleInclude,
                },
            },
        }
    }

    // Admission always uses TieredTopicFilter. This only refines its reason.
    fn internal_reason(&self, topic: &str) -> ScopeReason {
        match topic {
            TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC
            | TopicValidator::RMQ_SYS_TRANS_OP_HALF_TOPIC
            | TopicValidator::RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC
            | TopicValidator::RMQ_SYS_ROCKSDB_TRANS_OP_HALF_TOPIC
            | TopicValidator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC => ScopeReason::Transaction,
            TopicValidator::RMQ_SYS_SCHEDULE_TOPIC | "rmq_sys_wheel_timer" => ScopeReason::Timer,
            _ if PopAckConstants::is_start_with_revive_prefix(topic) => ScopeReason::Pop,
            _ if topic == self.broker => ScopeReason::Broker,
            _ if topic == self.cluster => ScopeReason::Cluster,
            _ if mix_all::is_lmq(Some(topic)) => ScopeReason::Lmq,
            _ => ScopeReason::System,
        }
    }
}

fn public_reason(topic: &str) -> ScopeReason {
    if topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
        ScopeReason::Retry
    } else if topic.starts_with(mix_all::DLQ_GROUP_TOPIC_PREFIX) {
        ScopeReason::DeadLetter
    } else {
        ScopeReason::User
    }
}

// V1 uses explicit tags, bytewise UTF-8 order and big-endian u64 lengths.
// Bump the domain version if the meaning of any persisted rule changes.
fn policy_hash(cluster: &str, broker: &str, scope: DataScope, rules: &ScopeRules) -> Digest {
    fn put_text(bytes: &mut Vec<u8>, value: &str) {
        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
        bytes.extend_from_slice(value.as_bytes());
    }
    let mut bytes = b"rocketmq-tiered-policy-v1\0".to_vec();
    put_text(&mut bytes, cluster);
    put_text(&mut bytes, broker);
    bytes.push(match scope {
        DataScope::JavaCompatible => 1,
        DataScope::AllMessages => 2,
        DataScope::RuleBased => 3,
    });
    bytes.extend_from_slice(&(rules.len() as u64).to_be_bytes());
    for (name, action) in rules {
        put_text(&mut bytes, name);
        bytes.push(match action {
            ScopeAction::Include => 1,
            ScopeAction::ArchiveOnly => 2,
            ScopeAction::Exclude => 3,
        });
    }
    Digest::of(&bytes)
}

#[cfg(test)]
mod tests;
