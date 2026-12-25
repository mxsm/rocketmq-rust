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

use std::sync::Arc;

use super::{GpuiAdminProvider, ProviderFailure, query_for_revision, select_admin};

#[derive(Clone, PartialEq)]
pub(crate) struct SafeTopicRate {
    pub topic: String,
    pub produced_messages_24h: Option<u64>,
    pub produce_tps: Option<f64>,
    pub consume_tps: Option<f64>,
    pub failed_targets: usize,
}

/// Groups in the ranking of the overview.
const RANKED_GROUPS: usize = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SafeConsumerBacklog {
    pub group_count: Option<usize>,
    pub complete_backlog: Option<i64>,
    pub failed_targets: usize,
    pub ranking: BacklogRanking,
}

/// The groups with the largest known lag, and what the ranking cannot know.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BacklogRanking {
    pub groups: Vec<RankedGroup>,
    /// Groups with a failed read. Their lag can be larger than each lag in the ranking.
    pub unknown_groups: usize,
    /// All master Brokers listed their groups.
    pub discovery_complete: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedGroup {
    pub group: String,
    /// Always positive.
    pub backlog: i64,
    pub system: bool,
}

impl GpuiAdminProvider {
    pub async fn topic_rates(
        self: &Arc<Self>,
        revision: u64,
        topics: Vec<String>,
    ) -> Result<Vec<SafeTopicRate>, ProviderFailure> {
        let this = Arc::clone(self);
        self.run_owned("gpui-dashboard-topic-rates", move |cancellation| async move {
            let guard = this.query_session.read().await;
            let session = query_for_revision(&guard, revision)?;
            select_admin(cancellation, session.topic_rates(&topics))
                .await
                .map(|rates| {
                    rates
                        .into_iter()
                        .map(|rate| SafeTopicRate {
                            topic: rate.topic,
                            produced_messages_24h: rate.produced_messages_24h,
                            produce_tps: rate.produce_tps,
                            consume_tps: rate.consume_tps,
                            failed_targets: rate.failed_targets,
                        })
                        .collect()
                })
        })
        .await
    }

    /// Reads the total and the ranking at once.
    pub async fn consumer_backlog(self: &Arc<Self>, revision: u64) -> Result<SafeConsumerBacklog, ProviderFailure> {
        let this = Arc::clone(self);
        self.run_owned("gpui-dashboard-consumer-backlog", move |cancellation| async move {
            let guard = this.query_session.read().await;
            let session = query_for_revision(&guard, revision)?;
            select_admin(cancellation, session.consumer_backlog())
                .await
                .map(|backlog| SafeConsumerBacklog {
                    group_count: backlog.summary.group_count,
                    complete_backlog: backlog.summary.complete_backlog,
                    failed_targets: backlog.summary.failed_targets,
                    ranking: BacklogRanking {
                        groups: backlog
                            .largest(RANKED_GROUPS)
                            .into_iter()
                            .filter_map(|group| {
                                Some(RankedGroup {
                                    group: group.group.clone(),
                                    backlog: group.backlog?,
                                    system: group.system,
                                })
                            })
                            .collect(),
                        unknown_groups: backlog.unknown_groups(),
                        discovery_complete: backlog.discovery_complete,
                    },
                })
        })
        .await
    }
}
