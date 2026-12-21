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

//! Read the preconditions for a change from one pinned master. These methods
//! are available without the separate mutation capability.

use cheetah_string::CheetahString;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::supervised_mutation::{BrokerMutationConfigState, MessageRequestModeStateBody};
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{DefaultMQAdminExt, SubscriptionGroupConfigVersioned, TopicConfigVersioned};
use crate::{ClientError, ClientResult};

impl DefaultMQAdminExt {
    /// Query the six conditional Broker settings and generation (339).
    /// A peer that rejects the request retains its numeric Broker response code.
    ///
    /// # Errors
    /// Fails on redirection, an invalid target, a failed request or incomplete state.
    pub async fn conditional_broker_config_at(
        &self,
        endpoint: &CheetahString,
    ) -> ClientResult<BrokerMutationConfigState> {
        self.check_metadata_target(endpoint)?;
        self.inner()
            .mq_client_api()?
            .read_conditional_broker(endpoint, self.inner().remoting_timeout_millis()?)
            .await
    }

    // Request 352 can create an absent group on Java Brokers. Enforce the
    // Rust-only capability check here, even for direct SDK callers. A missing
    // object response to 339 proves nothing about the requested topic or group.
    async fn check_conditional_peer(&self, endpoint: &CheetahString) -> ClientResult<()> {
        match self.conditional_broker_config_at(endpoint).await {
            Ok(_) => Ok(()),
            Err(error) if error.broker_response_code() == Some(ResponseCode::SubscriptionGroupNotExist.to_i32()) => {
                Err(ClientError::response_process_failed(
                    "read_conditional_state",
                    "invalid capability response",
                ))
            }
            Err(error) => Err(error),
        }
    }

    /// Read one topic and its explicit version (351). Returns `None` for a
    /// static topic with a queue mapping. A missing topic remains a Broker error.
    ///
    /// # Errors
    /// Fails on redirection, an invalid target, a failed request or incomplete state.
    pub async fn conditional_topic_config_at(
        &self,
        endpoint: &CheetahString,
        topic: &str,
    ) -> ClientResult<Option<TopicConfigVersioned>> {
        if !TopicValidator::validate_topic(topic).valid() {
            return Err(ClientError::illegal_argument("invalid topic"));
        }
        self.check_metadata_target(endpoint)?;
        self.inner()
            .mq_client_api()?
            .read_conditional_topic(endpoint, topic, self.inner().remoting_timeout_millis()?)
            .await
    }

    /// Verify support (339), then read an exact group and its explicit version (352).
    ///
    /// # Errors
    /// Fails on redirection, an invalid target, a failed request or incomplete state.
    pub async fn conditional_group_config_at(
        &self,
        endpoint: &CheetahString,
        group: &str,
    ) -> ClientResult<SubscriptionGroupConfigVersioned> {
        validate_subscription_group_name(group).map_err(|_| ClientError::illegal_argument("invalid consumer group"))?;
        self.check_conditional_peer(endpoint).await?;
        self.inner()
            .mq_client_api()?
            .read_conditional_group(endpoint, group, self.inner().remoting_timeout_millis()?)
            .await
    }

    /// Inspect an exact topic/group mode (403). Only an explicit null means absent.
    ///
    /// # Errors
    /// Fails on redirection, an invalid target, an unknown mode, an invalid
    /// share count, a failed request or incomplete state.
    pub async fn conditional_request_mode_at(
        &self,
        endpoint: &CheetahString,
        topic: &str,
        group: &str,
    ) -> ClientResult<MessageRequestModeStateBody> {
        self.check_metadata_target(endpoint)?;
        if !TopicValidator::validate_topic(topic).valid() || validate_subscription_group_name(group).is_err() {
            return Err(ClientError::illegal_argument("invalid request mode target"));
        }
        self.inner()
            .mq_client_api()?
            .read_conditional_mode(endpoint, topic, group, self.inner().remoting_timeout_millis()?)
            .await
    }
}
