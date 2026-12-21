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

use std::collections::HashMap;

use cheetah_string::CheetahString;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::attribute::attribute_parser::AttributeParser;
use rocketmq_protocol::protocol::subscription::group_retry_policy::GroupRetryPolicy;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

use crate::commands::CommandExecute;
use crate::commands::update_preview::{Resets, confirm_update};
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerOperationResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerService;
use rocketmq_admin_core::client_adapter::services::consumer::UpdateSubscriptionGroupRequest;

#[derive(Debug, Clone, Parser)]
pub struct UpdateSubGroupSubCommand {
    #[arg(
        short = 'b',
        long = "brokerAddr",
        required = false,
        help = "create subscription group to which broker"
    )]
    broker_addr: Option<String>,

    #[arg(
        short = 'c',
        long = "clusterName",
        required = false,
        help = "create subscription group to which cluster"
    )]
    cluster_name: Option<String>,

    #[arg(short = 'g', long = "groupName", required = true, help = "consumer group name")]
    group_name: String,

    #[arg(short = 's', long = "consumeEnable", required = false, help = "consume enable")]
    consume_enable: Option<bool>,

    #[arg(
        short = 'm',
        long = "consumeFromMinEnable",
        required = false,
        help = "from min offset"
    )]
    consume_from_min_enable: Option<bool>,

    #[arg(short = 'd', long = "consumeBroadcastEnable", required = false, help = "broadcast")]
    consume_broadcast_enable: Option<bool>,

    #[arg(
        short = 'o',
        long = "consumeMessageOrderly",
        required = false,
        help = "consume message orderly"
    )]
    consume_message_orderly: Option<bool>,

    #[arg(short = 'q', long = "retryQueueNums", required = false, help = "retry queue nums")]
    retry_queue_nums: Option<i32>,

    #[arg(short = 'r', long = "retryMaxTimes", required = false, help = "retry max times")]
    retry_max_times: Option<i32>,

    #[arg(
        short = 'p',
        long = "groupRetryPolicy",
        required = false,
        help = "a json string for retry policy ( e.g. \
                {\"type\":\"EXPONENTIAL\",\"exponentialRetryPolicy\":{\"initial\":5000,\"max\":7200000,\"multiplier\":\
                2}} or {\"type\":\"CUSTOMIZED\",\"customizedRetryPolicy\":{\"next\":[1000,5000,10000]}} )"
    )]
    group_retry_policy: Option<String>,

    #[arg(
        short = 'i',
        long = "brokerId",
        required = false,
        help = "consumer from which broker id"
    )]
    broker_id: Option<u64>,

    #[arg(
        short = 'w',
        long = "whichBrokerWhenConsumeSlowly",
        required = false,
        help = "which broker id when consume slowly"
    )]
    which_broker_when_consume_slowly: Option<u64>,

    #[arg(
        short = 'a',
        long = "notifyConsumerIdsChanged",
        required = false,
        help = "notify consumerId changed"
    )]
    notify_consumer_ids_changed: Option<bool>,

    #[arg(long = "attributes", required = false, help = "attribute(+a=b,+c=d,-e)")]
    attributes: Option<String>,

    #[arg(
        short = 'y',
        long = "yes",
        help = "Skip confirmation but still warn about reset fields"
    )]
    skip_confirm: bool,
}

impl UpdateSubGroupSubCommand {
    fn request(&self) -> CanonicalResult<UpdateSubscriptionGroupRequest> {
        let mut subscription_group_config = SubscriptionGroupConfig::new(self.group_name.as_str().into());
        subscription_group_config.set_consume_broadcast_enable(false);
        subscription_group_config.set_consume_from_min_enable(false);

        if let Some(consume_enable) = self.consume_enable {
            subscription_group_config.set_consume_enable(consume_enable);
        }
        if let Some(consume_from_min_enable) = self.consume_from_min_enable {
            subscription_group_config.set_consume_from_min_enable(consume_from_min_enable);
        }
        if let Some(consume_broadcast_enable) = self.consume_broadcast_enable {
            subscription_group_config.set_consume_broadcast_enable(consume_broadcast_enable);
        }
        if let Some(consume_message_orderly) = self.consume_message_orderly {
            subscription_group_config.set_consume_message_orderly(consume_message_orderly);
        }

        if let Some(retry_queue_nums) = self.retry_queue_nums {
            subscription_group_config.set_retry_queue_nums(retry_queue_nums);
        }
        if let Some(retry_max_times) = self.retry_max_times {
            subscription_group_config.set_retry_max_times(retry_max_times);
        }
        if let Some(ref group_retry_policy) = self.group_retry_policy {
            match serde_json::from_str::<GroupRetryPolicy>(group_retry_policy.as_str()) {
                Ok(value) => subscription_group_config.set_group_retry_policy(value),
                Err(source) => {
                    return Err(crate::errors::serialization_failed_by("JSON", source));
                }
            }
        }

        if let Some(broker_id) = self.broker_id {
            subscription_group_config.set_broker_id(broker_id);
        }
        if let Some(which_broker_when_consume_slowly) = self.which_broker_when_consume_slowly {
            subscription_group_config.set_which_broker_when_consume_slowly(which_broker_when_consume_slowly);
        }

        if let Some(notify_consumer_ids_changed) = self.notify_consumer_ids_changed {
            subscription_group_config.set_notify_consumer_ids_changed_enable(notify_consumer_ids_changed);
        }

        if let Some(ref attributes) = self.attributes {
            match AttributeParser::parse_to_map(attributes.as_str()) {
                Ok(attributes) => {
                    let attributes_modification = attributes
                        .into_iter()
                        .map(|(k, v)| (k.into(), v.into()))
                        .collect::<HashMap<CheetahString, CheetahString>>();
                    subscription_group_config.set_attributes(attributes_modification);
                }
                Err(reason) => {
                    return Err(crate::errors::argument_invalid(format!(
                        "invalid subscription group attributes {attributes}: {reason}"
                    )));
                }
            }
        }

        UpdateSubscriptionGroupRequest::try_new(
            self.broker_addr.clone(),
            self.cluster_name.clone(),
            subscription_group_config,
        )
    }

    fn compare(&self, current: &SubscriptionGroupConfig, target: &SubscriptionGroupConfig, resets: &mut Resets) {
        resets.omitted(
            "consume-enable",
            self.consume_enable.is_some(),
            current.consume_enable(),
            target.consume_enable(),
        );
        resets.omitted(
            "consume-from-min-enable",
            self.consume_from_min_enable.is_some(),
            current.consume_from_min_enable(),
            target.consume_from_min_enable(),
        );
        resets.omitted(
            "consume-broadcast-enable",
            self.consume_broadcast_enable.is_some(),
            current.consume_broadcast_enable(),
            target.consume_broadcast_enable(),
        );
        resets.omitted(
            "consume-message-orderly",
            self.consume_message_orderly.is_some(),
            current.consume_message_orderly(),
            target.consume_message_orderly(),
        );
        resets.omitted(
            "retry-max-times",
            self.retry_max_times.is_some(),
            current.retry_max_times(),
            target.retry_max_times(),
        );
        resets.omitted(
            "retry-queue-nums",
            self.retry_queue_nums.is_some(),
            current.retry_queue_nums(),
            target.retry_queue_nums(),
        );
        resets.omitted(
            "broker-id",
            self.broker_id.is_some(),
            current.broker_id(),
            target.broker_id(),
        );
        resets.omitted(
            "which-broker-when-consume-slowly",
            self.which_broker_when_consume_slowly.is_some(),
            current.which_broker_when_consume_slowly(),
            target.which_broker_when_consume_slowly(),
        );
        resets.omitted(
            "notify-consumer-ids-changed",
            self.notify_consumer_ids_changed.is_some(),
            current.notify_consumer_ids_changed_enable(),
            target.notify_consumer_ids_changed_enable(),
        );
        resets.omitted(
            "group-sys-flag",
            false,
            current.group_sys_flag(),
            target.group_sys_flag(),
        );
        resets.omitted(
            "consume-timeout-minute",
            false,
            current.consume_timeout_minute(),
            target.consume_timeout_minute(),
        );

        // Do not print subscription expressions, retry schedules or attributes.
        // With no -p the target has the default policy and no custom schedules.
        let policy = current.group_retry_policy();
        if self.group_retry_policy.is_none()
            && (policy.type_() != target.group_retry_policy().type_()
                || policy.exponential_retry_policy().is_some()
                || policy.customized_retry_policy().is_some())
        {
            resets.omitted("group-retry-policy", false, "configured", "default");
        }
        if current.subscription_data_set().is_some() {
            resets.omitted("subscription-data-set", false, "configured", "unset");
        }
        // Attributes are applied as a delta by the Broker, so omitting them preserves them.
    }

    fn print_result(
        subscription_group_config: &SubscriptionGroupConfig,
        result: ConsumerOperationResult,
    ) -> CanonicalResult<()> {
        for broker_addr in &result.broker_addrs {
            println!("Create subscription group to {} success.", broker_addr);
            println!("{:#?}", subscription_group_config);
        }
        for failure in &result.failures {
            eprintln!(
                "UpdateSubGroupSubCommand: Failed to create or update subscription group config for broker with \
                 address {}: {}",
                failure.broker_addr, failure.error
            );
        }
        if result.failures.is_empty() {
            Ok(())
        } else {
            Err(crate::errors::broker_response_failed("UPDATE_SUBSCRIPTION_GROUP", -1))
        }
    }
}

impl CommandExecute for UpdateSubGroupSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = self.request()?;
        let config = request.config().clone();
        let preview =
            ConsumerService::preview_subscription_group_update(request, credentials.clone(), client_runtime.clone())
                .await?;
        if !confirm_update(
            &client_runtime,
            "updateSubGroup",
            preview.brokers(),
            preview.without_master(),
            self.skip_confirm,
            |current, resets| self.compare(current, &config, resets),
        )
        .await?
        {
            return Ok(());
        }
        let result = preview.execute(credentials, client_runtime).await?;
        Self::print_result(&config, result)
    }
}

#[cfg(test)]
mod tests {
    use crate::commands::consumer::update_sub_group_sub_command::UpdateSubGroupSubCommand;

    use clap::Parser;

    #[test]
    fn test_create_subscription_configuration_with_short_commands() {
        let args = vec![
            vec![""],
            vec!["-b", "127.0.0.1:3434"],
            vec!["-c", "some-cluster-name"],
            vec!["-g", "some-group-name"],
            vec!["-s", "true"],
            vec!["-m", "true"],
            vec!["-d", "true"],
            vec!["-o", "true"],
            vec!["-q", "10"],
            vec!["-r", "20"],
            vec![
                "-p",
                "{\"type\":\"CUSTOMIZED\",\"customizedRetryPolicy\":{\"next\":[1000,5000,10000]}}",
            ],
            vec!["-i", "2"],
            vec!["-w", "3"],
            vec!["-a", "true"],
            vec!["--attributes", "+a=b,+c=d,-e"],
        ];

        let args = args.concat();

        let cmd = UpdateSubGroupSubCommand::try_parse_from(args).unwrap();
        assert_eq!(Some("127.0.0.1:3434"), cmd.broker_addr.as_deref());
        assert_eq!(Some("some-cluster-name"), cmd.cluster_name.as_deref());
        assert_eq!("some-group-name", cmd.group_name.as_str());
        assert_eq!(Some(true), cmd.consume_enable);
        assert_eq!(Some(true), cmd.consume_from_min_enable);
        assert_eq!(Some(true), cmd.consume_broadcast_enable);
        assert_eq!(Some(true), cmd.consume_message_orderly);
        assert_eq!(Some(10), cmd.retry_queue_nums);
        assert_eq!(Some(20), cmd.retry_max_times);
        assert_eq!(
            Some("{\"type\":\"CUSTOMIZED\",\"customizedRetryPolicy\":{\"next\":[1000,5000,10000]}}"),
            cmd.group_retry_policy.as_deref()
        );
        assert_eq!(Some(2), cmd.broker_id);
        assert_eq!(Some(3), cmd.which_broker_when_consume_slowly);
        assert_eq!(Some(true), cmd.notify_consumer_ids_changed);
        assert_eq!(Some("+a=b,+c=d,-e"), cmd.attributes.as_deref());
    }

    #[test]
    fn test_create_subscription_configuration_with_long_commands() {
        let args = vec![
            vec![""],
            vec!["--brokerAddr", "127.0.0.1:3455"],
            vec!["--clusterName", "some-cluster-name-2"],
            vec!["--groupName", "some-group-name-2"],
            vec!["--consumeEnable", "false"],
            vec!["--consumeFromMinEnable", "false"],
            vec!["--consumeBroadcastEnable", "false"],
            vec!["--consumeMessageOrderly", "false"],
            vec!["--retryQueueNums", "10"],
            vec!["--retryMaxTimes", "20"],
            vec![
                "--groupRetryPolicy",
                "{\"type\":\"CUSTOMIZED\",\"customizedRetryPolicy\":{\"next\":[1000,5000,10000]}}",
            ],
            vec!["--brokerId", "2"],
            vec!["--whichBrokerWhenConsumeSlowly", "3"],
            vec!["--notifyConsumerIdsChanged", "true"],
            vec!["--attributes", "+a=b,+c=d,-e"],
        ];

        let args = args.concat();

        let cmd = UpdateSubGroupSubCommand::try_parse_from(args).unwrap();
        assert_eq!(Some("127.0.0.1:3455"), cmd.broker_addr.as_deref());
        assert_eq!(Some("some-cluster-name-2"), cmd.cluster_name.as_deref());
        assert_eq!("some-group-name-2", cmd.group_name.as_str());
        assert_eq!(Some(false), cmd.consume_enable);
        assert_eq!(Some(false), cmd.consume_from_min_enable);
        assert_eq!(Some(false), cmd.consume_broadcast_enable);
        assert_eq!(Some(false), cmd.consume_message_orderly);
        assert_eq!(Some(10), cmd.retry_queue_nums);
        assert_eq!(Some(20), cmd.retry_max_times);
        assert_eq!(
            Some("{\"type\":\"CUSTOMIZED\",\"customizedRetryPolicy\":{\"next\":[1000,5000,10000]}}"),
            cmd.group_retry_policy.as_deref()
        );
        assert_eq!(Some(2), cmd.broker_id);
        assert_eq!(Some(3), cmd.which_broker_when_consume_slowly);
        assert_eq!(Some(true), cmd.notify_consumer_ids_changed);
        assert_eq!(Some("+a=b,+c=d,-e"), cmd.attributes.as_deref());
    }

    #[test]
    fn test_java_default_subscription_flags_are_preserved() {
        let cmd = UpdateSubGroupSubCommand::try_parse_from([
            "updateSubGroup",
            "--brokerAddr",
            "127.0.0.1:10911",
            "--groupName",
            "group-a",
        ])
        .unwrap();

        let request = cmd.request().unwrap();

        assert!(!request.config().consume_from_min_enable());
        assert!(!request.config().consume_broadcast_enable());
    }
}
