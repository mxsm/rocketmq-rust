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

//! Reset one queue on one explicit Broker. No topic-wide fallback is safe here.

use std::ops::RangeInclusive;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{BrokerAdmin as _, ClientRuntime, DefaultMQAdminExt, MQAdminTopicStatsReadExt as _};
use rocketmq_error::Result as CanonicalResult;
use rocketmq_protocol::code::response_code::ResponseCode;

use super::{admin_builder_with_credentials, trim_optional_string, trim_required_cheetah, MessageQueue, OffsetService};
use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::errors;
use crate::core::security::AdminCredentials;

/// A queue position supplied directly or resolved by the selected Broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueResetPosition {
    Offset(u64),
    Timestamp(u64),
}

/// A single queue never expands into a topic or cluster reset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetQueueOffsetRequest {
    group: CheetahString,
    topic: CheetahString,
    broker: CheetahString,
    queue_id: i32,
    position: QueueResetPosition,
    namesrv_addr: Option<String>,
}

impl ResetQueueOffsetRequest {
    /// # Errors
    /// Rejects empty identifiers, negative queue IDs and values outside Java's signed long range.
    pub fn try_new(
        group: impl Into<String>,
        topic: impl Into<String>,
        broker: impl Into<String>,
        queue_id: i32,
        position: QueueResetPosition,
    ) -> CanonicalResult<Self> {
        if queue_id < 0 {
            return Err(errors::admin_validation_failed(
                "queue",
                "expected a nonnegative queue ID",
            ));
        }
        let (field, number) = match position {
            QueueResetPosition::Offset(offset) => ("offset", offset),
            QueueResetPosition::Timestamp(timestamp) => ("timestamp", timestamp),
        };
        if i64::try_from(number).is_err() {
            return Err(errors::admin_validation_failed(field, "expected a signed long"));
        }
        Ok(Self {
            group: trim_required_cheetah("group", group)?,
            topic: trim_required_cheetah("topic", topic)?,
            broker: trim_required_cheetah("broker", broker)?,
            queue_id,
            position,
            namesrv_addr: None,
        })
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn group(&self) -> &CheetahString {
        &self.group
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn broker(&self) -> &CheetahString {
        &self.broker
    }

    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }

    pub fn position(&self) -> QueueResetPosition {
        self.position
    }

    async fn queue_bounds(&self, admin: &DefaultMQAdminExt) -> CanonicalResult<(MessageQueue, RangeInclusive<i64>)> {
        // Search (29) can create an absent queue and commit (15) precedes
        // the Broker's range check (222). Validate the physical queue first.
        let stats = admin
            .topic_stats_at(self.broker.clone(), self.topic.clone())
            .await
            .map_err(|err| errors::mutation_error("getTopicStatsInfo", err))?;
        let mut rows = stats
            .into_offset_table()
            .into_iter()
            .filter(|(queue, _)| queue.topic() == &self.topic && queue.queue_id() == self.queue_id);
        let (queue, limits) = rows
            .next()
            .ok_or_else(|| errors::admin_validation_failed("queue", "queue not found on this Broker"))?;
        let min = limits.get_min_offset();
        let max = limits.get_max_offset();
        if rows.next().is_some() || min < 0 || max < min {
            return Err(rocketmq_error::Error::new(&rocketmq_error::ROUTE_TOPIC_INCONSISTENT));
        }
        Ok((queue, min..=max.saturating_add(1)))
    }

    async fn check_broker(&self, admin: &DefaultMQAdminExt) -> CanonicalResult<()> {
        // Client-side reset ignores queueId and offset on request 222. A
        // replica must not receive a commit even if reset mode is enabled.
        const MODE: &str = "useServerSideResetOffset";
        const ROLE: &str = "brokerRole";
        let config = admin
            .get_broker_config(self.broker.clone())
            .await
            .map_err(|err| errors::mutation_error("getBrokerConfig", err))?;
        let invalid = if config
            .get(ROLE)
            .is_some_and(|role| role.trim().eq_ignore_ascii_case("SLAVE"))
        {
            ROLE
        } else if !config.get(MODE).is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            MODE
        } else {
            return Ok(());
        };
        Err(rocketmq_error::Error::new(&rocketmq_error::CORE_CONFIGURATION_INVALID)
            .with_context(rocketmq_error::ErrorContext::new().with_text(rocketmq_error::fields::KEY, invalid)))
    }

    async fn apply(self, admin: &DefaultMQAdminExt) -> CanonicalResult<u64> {
        self.check_broker(admin).await?;
        let (queue, range) = self.queue_bounds(admin).await?;
        let offset = match self.position {
            QueueResetPosition::Offset(offset) => offset,
            QueueResetPosition::Timestamp(timestamp) => admin
                .search_physical_queue_offset(&self.broker, &queue, timestamp)
                .await
                .map_err(|err| errors::mutation_error("searchOffset", err))?,
        };
        if !i64::try_from(offset).is_ok_and(|value| range.contains(&value)) {
            return Err(errors::admin_validation_failed(
                "offset",
                "position outside the retained range",
            ));
        }
        admin
            .reset_physical_queue_offset_checked(&self.broker, self.group, &queue, offset)
            .await
            .map_err(|err| {
                // The SDK reports a missing or unreadable 222 body as an exception
                // carrying SUCCESS. The commit already ran, so this is a remote failure.
                if errors::mutation_response_code(&err) == Some(ResponseCode::Success) {
                    return errors::broker_operation_failed("resetOffsetByQueueId", "invalid acknowledgement");
                }
                errors::mutation_error("resetOffsetByQueueId", err)
            })?;
        Ok(offset)
    }
}

impl OffsetService {
    /// Reset one queue and return the offset supplied to the Broker.
    ///
    /// # Errors
    /// Replica roles, missing or disabled server-side resets and lookup errors prevent the write.
    /// A failed notification can follow a successful offset update. Check the queue before retrying.
    pub async fn reset_queue_offset_by_request_with_credentials(
        request: ResetQueueOffsetRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<u64> {
        let mut builder = AdminBuilder::new().vip_channel_enabled(false);
        if let Some(addr) = request.namesrv_addr.as_deref() {
            builder = builder.namesrv_addr(addr);
        }
        let mut admin = admin_builder_with_credentials(builder, credentials, client_runtime)
            .build_and_start()
            .await?;
        let result = request.apply(&admin).await;
        admin.shutdown().await;
        result
    }
}
