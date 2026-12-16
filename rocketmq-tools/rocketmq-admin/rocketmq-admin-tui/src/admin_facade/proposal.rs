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

//! The paired connection can only supply a draft. This adapter is called by
//! the local review worker following explicit operator input.

use super::TuiAdminFacade;
use rocketmq_admin_core::client_adapter::services::topic::TopicUpdateTracker;
use rocketmq_admin_core::core::supervised_mutation::{ExpectedState, TopicMessageType, TopicReplacement};
use rocketmq_admin_core::core::topic::{TopicConfigFieldsPatch, TopicUpdateReport};
use rocketmq_admin_core::mutation_client_adapter::{
    MutationAdminBuilder, ReviewedTopic, ReviewedTopicTarget, TopicReviewError,
};
use rocketmq_tui_protocol::{ProposalMessageType, ProposalTarget, ProposalTargetResult, TopicProposalParams};

#[must_use = "commit or close the review on its owning worker"]
pub(crate) struct TopicReview {
    inner: ReviewedTopic,
    lines: Vec<String>,
}

pub(crate) struct TopicCommit {
    pub(crate) report: TopicUpdateReport,
    /// Current and reviewed values stay in the operator window.
    pub(crate) refresh: Vec<String>,
}

const INVALID: &str = "Check the topic and fields. Existing topics need at least one selected field.";
const SCOPE: &str = "OUT_OF_SCOPE · Check the selected environment and pinned masters.";

impl TuiAdminFacade {
    pub(crate) async fn preflight_topic(
        &self,
        input: &TopicProposalParams,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> Result<TopicReview, &'static str> {
        input.validate().map_err(|_| INVALID)?;
        let scope = self.context_scope().ok_or(SCOPE)?;
        let topic = input.topic.as_deref().ok_or(INVALID)?;
        let name = input.target.as_deref().ok_or(INVALID)?;
        let broker = match input.target_type.ok_or(INVALID)? {
            ProposalTarget::Broker if scope.masters().any(|b| b == name) => Some(name),
            ProposalTarget::Cluster if name == scope.cluster() => None,
            _ => return Err(SCOPE),
        };
        if !scope.masters().all(ProposalTargetResult::valid_broker_name) {
            return Err(SCOPE);
        }
        let patch = TopicConfigFieldsPatch {
            read_queue_nums: input.read_queue_nums,
            write_queue_nums: input.write_queue_nums,
            perm: input.perm,
            order: input.order,
            message_type: input.message_type.map(|message_type| match message_type {
                ProposalMessageType::Normal => TopicMessageType::Normal,
                ProposalMessageType::Fifo => TopicMessageType::Fifo,
                ProposalMessageType::Delay => TopicMessageType::Delay,
                ProposalMessageType::Transaction => TopicMessageType::Transaction,
                ProposalMessageType::Unspecified => TopicMessageType::Unspecified,
            }),
        };
        let mut builder = MutationAdminBuilder::new(self.client_runtime());
        if self.requires_tls() {
            builder = builder.require_verified_tls();
        }
        if let Some(credentials) = self.credentials.clone() {
            builder = builder.credentials(credentials);
        }
        let defaults = TopicReplacement {
            read_queue_nums: 8,
            write_queue_nums: 8,
            perm: 6,
            order: false,
            message_type: TopicMessageType::Normal,
        };
        let budget = tokio::time::timeout(rocketmq_tui_protocol::limits::SNAPSHOT_TIMEOUT, cancelled);
        let interrupted = async {
            let _ = budget.await;
        };
        let inner = builder
            .review_topic(scope, broker, topic, patch, &defaults, interrupted)
            .await
            .map_err(|error| match error {
                TopicReviewError::Invalid => INVALID,
                TopicReviewError::Cancelled => "Preflight expired. No changes were submitted.",
                TopicReviewError::OutOfScope => SCOPE,
                TopicReviewError::Unavailable => "Cannot verify topic state. Check connectivity, TLS and permissions.",
                TopicReviewError::MixedPresence => "Topic exists on only some masters. Review each broker separately.",
            })?;
        let lines = describe(inner.targets(), Some(input));
        Ok(TopicReview { inner, lines })
    }
}

impl TopicReview {
    pub(crate) fn lines(&self) -> &[String] {
        &self.lines
    }

    pub(crate) fn tracker(&self) -> TopicUpdateTracker {
        self.inner.tracker()
    }

    pub(crate) async fn close(self) {
        self.inner.close().await;
    }

    pub(crate) async fn commit(self) -> TopicCommit {
        let (report, conflicts) = self.inner.commit().await;
        TopicCommit {
            report,
            refresh: describe(&conflicts, None),
        }
    }
}

fn describe(rows: &[ReviewedTopicTarget], draft: Option<&TopicProposalParams>) -> Vec<String> {
    let mut lines = Vec::new();
    for row in rows {
        let op = match (row.state, draft) {
            (ExpectedState::Absent, Some(_)) => "absent · create".into(),
            (ExpectedState::Present { version }, Some(_)) => format!("version {version} · edit selected fields"),
            (ExpectedState::Absent, None) => "now absent · current -> reviewed".into(),
            (ExpectedState::Present { version }, None) => format!("now version {version} · current -> reviewed"),
        };
        lines.push(format!("{} ({op})", row.broker_name));
        let defaults = draft.filter(|_| row.current.is_none()).map_or([false; 5], |input| {
            [
                input.read_queue_nums.is_none(),
                input.write_queue_nums.is_none(),
                input.perm.is_none(),
                input.order.is_none(),
                input.message_type.is_none(),
            ]
        });
        let current = row.current.as_ref().map(values);
        for (index, (name, desired)) in values(&row.desired).into_iter().enumerate() {
            let before = current.as_ref().map_or("absent", |c| c[index].1.as_str());
            let source = if defaults[index] { " [default]" } else { "" };
            lines.push(format!("  {name}: {before} -> {desired}{source}"));
        }
        if let Some(order) = &row.order {
            let count = |queues: Option<u32>| queues.map_or_else(|| "absent".to_owned(), |n| n.to_string());
            lines.push(format!(
                "  NameServer order queues: {} -> {}",
                count(order.before),
                count(order.desired)
            ));
        }
    }
    lines
}

fn values(config: &TopicReplacement) -> [(&'static str, String); 5] {
    let message_type = match config.message_type {
        TopicMessageType::Normal => "normal",
        TopicMessageType::Fifo => "fifo",
        TopicMessageType::Delay => "delay",
        TopicMessageType::Transaction => "transaction",
        TopicMessageType::Unspecified => "unspecified",
    };
    [
        ("read_queue_nums", config.read_queue_nums.to_string()),
        ("write_queue_nums", config.write_queue_nums.to_string()),
        ("perm", config.perm.to_string()),
        ("order", config.order.to_string()),
        ("message_type", message_type.to_owned()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_spells_out_all_creation_defaults_without_defaulting_an_edit() {
        let draft = TopicProposalParams {
            read_queue_nums: Some(12),
            ..Default::default()
        };
        let desired = TopicReplacement {
            read_queue_nums: 12,
            write_queue_nums: 8,
            perm: 6,
            order: false,
            message_type: TopicMessageType::Normal,
        };
        let mut row = ReviewedTopicTarget {
            broker_name: "master".into(),
            state: ExpectedState::Absent,
            current: None,
            desired: desired.clone(),
            order: None,
        };
        let lines = describe(std::slice::from_ref(&row), Some(&draft));
        assert_eq!(lines[1], "  read_queue_nums: absent -> 12");
        assert_eq!(lines[2], "  write_queue_nums: absent -> 8 [default]");
        assert_eq!(lines[3], "  perm: absent -> 6 [default]");
        assert_eq!(lines[4], "  order: absent -> false [default]");
        assert_eq!(lines[5], "  message_type: absent -> normal [default]");
        row.state = ExpectedState::Present { version: 7 };
        row.current = Some(TopicReplacement {
            read_queue_nums: 4,
            ..desired
        });
        let lines = describe(std::slice::from_ref(&row), Some(&draft));
        assert!(lines.iter().all(|line| !line.contains("default")));
        assert_eq!(lines[1], "  read_queue_nums: 4 -> 12");
    }
}
