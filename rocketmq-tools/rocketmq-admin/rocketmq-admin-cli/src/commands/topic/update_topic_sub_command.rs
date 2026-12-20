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

use clap::Parser;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::topic::TopicValidator;

use crate::commands::CommandExecute;
use crate::commands::CommonArgs;
use crate::commands::update_preview::{Resets, confirm_update};
use rocketmq_admin_core::client_adapter::services::topic::TopicConfig;
use rocketmq_admin_core::client_adapter::services::topic::TopicService;
use rocketmq_admin_core::client_adapter::services::topic::TopicTarget;
use rocketmq_admin_core::client_adapter::services::topic::UpdateTopicRequest;
use rocketmq_admin_core::client_adapter::services::topic::UpdateTopicResult;
use rocketmq_model::common::config::TopicConfig as BrokerTopicConfig;
use rocketmq_model::common::{TopicFilterType, TopicSysFlag};

#[derive(Debug, Clone, Parser)]
pub struct UpdateTopicSubCommand {
    #[command(flatten)]
    common_args: CommonArgs,

    #[arg(
        short = 'b',
        long = "brokerAddr",
        required = false,
        conflicts_with = "cluster_name",
        help = "create topic to which broker"
    )]
    broker_addr: Option<String>,

    #[arg(
        short = 'c',
        long = "clusterName",
        required = false,
        conflicts_with = "broker_addr",
        help = "cluster that owns the topic"
    )]
    cluster_name: Option<String>,

    #[arg(short = 't', long = "topic", required = true, help = "topic name")]
    topic: String,

    #[arg(
        short = 'r',
        long = "readQueueNums",
        required = false,
        value_parser = clap::value_parser!(u32).range(1..=65535),
        help = "set read queue nums (default: 8)"
    )]
    read_queue_nums: Option<u32>,

    #[arg(
        short = 'w',
        long = "writeQueueNums",
        required = false,
        value_parser = clap::value_parser!(u32).range(1..=65535),
        help = "set write queue nums (default: 8)"
    )]
    write_queue_nums: Option<u32>,

    #[arg(
        short = 'p',
        long = "perm",
        required = false,
        value_parser = clap::builder::PossibleValuesParser::new(["2", "4", "6"]),
        help = "set topic's permission(2|4|6), intro[2:W 4:R; 6:RW]"
    )]
    perm: Option<String>,

    #[arg(
        short = 'o',
        long = "order",
        required = false,
        help = "set topic's order(true|false)"
    )]
    order: Option<bool>,

    #[arg(short = 'u', long = "unit", required = false, help = "is unit topic (true|false)")]
    unit: Option<bool>,

    #[arg(
        short = 's',
        long = "hasUnitSub",
        required = false,
        help = "has unit sub (true|false)"
    )]
    has_unit_sub: Option<bool>,

    #[arg(
        short = 'a',
        long = "attributes",
        required = false,
        help = "attribute modifications, for example +message.type=FIFO,-obsolete"
    )]
    attributes: Option<String>,
}

impl UpdateTopicSubCommand {
    fn request(&self) -> CanonicalResult<UpdateTopicRequest> {
        let target = if let Some(broker_addr) = &self.broker_addr {
            TopicTarget::Broker(broker_addr.trim().into())
        } else if let Some(cluster_name) = &self.cluster_name {
            TopicTarget::Cluster(cluster_name.trim().into())
        } else {
            return Err(crate::errors::argument_invalid(
                "UpdateTopicSubCommand: Either brokerAddr (-b) or clusterName (-c) must be provided",
            ));
        };

        let perm = self
            .perm
            .as_ref()
            .map(|perm| perm.parse::<u32>().expect("clap validated perm to be 2, 4, or 6"));

        UpdateTopicRequest::try_new(
            self.topic.clone(),
            target,
            self.read_queue_nums.unwrap_or(8),
            self.write_queue_nums.unwrap_or(8),
            perm,
            self.order,
            self.unit,
            self.has_unit_sub,
        )?
        .with_attribute_modification(self.attributes.clone())
        .map(|request| request.with_optional_namesrv_addr(self.common_args.namesrv_addr.clone()))
    }

    fn compare(&self, current: &BrokerTopicConfig, target: &TopicConfig, resets: &mut Resets) {
        resets.omitted(
            "read-queue-nums",
            self.read_queue_nums.is_some(),
            current.read_queue_nums,
            target.read_queue_nums as u32,
        );
        resets.omitted(
            "write-queue-nums",
            self.write_queue_nums.is_some(),
            current.write_queue_nums,
            target.write_queue_nums as u32,
        );
        resets.omitted("perm", self.perm.is_some(), current.perm, target.perm as u32);
        resets.omitted("order", self.order.is_some(), current.order, target.order);
        let flags = target.topic_sys_flag.unwrap_or_default() as u32;
        resets.omitted(
            "unit",
            self.unit.is_some(),
            TopicSysFlag::has_unit_flag(current.topic_sys_flag),
            TopicSysFlag::has_unit_flag(flags),
        );
        resets.omitted(
            "has-unit-sub",
            self.has_unit_sub.is_some(),
            TopicSysFlag::has_unit_sub_flag(current.topic_sys_flag),
            TopicSysFlag::has_unit_sub_flag(flags),
        );
        // The wire request replaces the entire mask, including bits without a CLI switch.
        let other = !TopicSysFlag::build_sys_flag(true, true);
        resets.omitted(
            "other-topic-sys-flags",
            false,
            current.topic_sys_flag & other,
            flags & other,
        );
        resets.omitted(
            "topic-filter-type",
            false,
            current.topic_filter_type,
            TopicFilterType::default(),
        );
        // Attributes are an explicit delta, not part of the full-field replacement.
    }

    fn print_result(result: UpdateTopicResult) {
        match &result.target {
            TopicTarget::Broker(broker_addr) => println!("create topic to {} success.", broker_addr),
            TopicTarget::Cluster(cluster_name) => println!("create topic to cluster {} success.", cluster_name),
        }
        if result.order_conf_updated {
            println!("order topic queue allocation configuration updated.");
        }
        println!("{:?}", result.config);
    }
}

impl CommandExecute for UpdateTopicSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let validation_result = TopicValidator::validate_topic(&self.topic);
        if !validation_result.valid() {
            return Err(crate::errors::argument_invalid(format!(
                "UpdateTopicSubCommand: Invalid topic name: {}",
                validation_result.remark().as_str()
            )));
        }

        let request = self.request()?;
        let config = request.config().clone();
        let preview = TopicService::preview_topic_update(request, credentials.clone(), client_runtime.clone()).await?;
        if !confirm_update(
            &client_runtime,
            "updateTopic",
            preview.brokers(),
            preview.without_master(),
            self.common_args.skip_confirm,
            |current, resets| self.compare(current, &config, resets),
        )
        .await?
        {
            return Ok(());
        }
        let result = preview.execute(credentials, client_runtime).await?;
        Self::print_result(result);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_topic_sub_command_parse_broker_mode() {
        let args = vec![
            "update-topic",
            "-t",
            "test-topic",
            "-b",
            "127.0.0.1:10911",
            "-r",
            "8",
            "-w",
            "8",
            "-p",
            "6",
        ];

        let cmd = UpdateTopicSubCommand::try_parse_from(args);
        assert!(cmd.is_ok());

        let cmd = cmd.unwrap();
        assert_eq!(cmd.topic, "test-topic");
        assert_eq!(cmd.broker_addr, Some("127.0.0.1:10911".to_string()));
        assert_eq!(cmd.read_queue_nums, Some(8));
        assert_eq!(cmd.write_queue_nums, Some(8));
        assert_eq!(cmd.perm, Some("6".to_string()));
    }

    #[test]
    fn cluster_mode() {
        let args = vec!["update-topic", "-t", "test-topic", "-c", "DefaultCluster"];

        let cmd = UpdateTopicSubCommand::try_parse_from(args);
        assert!(cmd.is_ok());

        let cmd = cmd.unwrap();
        assert_eq!(cmd.cluster_name, Some("DefaultCluster".to_string()));
        assert!(cmd.broker_addr.is_none());
        assert_eq!(cmd.read_queue_nums, None);
        assert_eq!(cmd.write_queue_nums, None);
        let request = cmd.request().unwrap();
        assert_eq!(request.config().read_queue_nums, 8);
        assert_eq!(request.config().write_queue_nums, 8);
    }

    #[test]
    fn conflicting_args() {
        let args = vec![
            "update-topic",
            "-t",
            "test-topic",
            "-b",
            "127.0.0.1:10911",
            "-c",
            "DefaultCluster",
        ];

        let cmd = UpdateTopicSubCommand::try_parse_from(args);
        assert!(cmd.is_err());
    }

    #[test]
    fn update_topic_attributes_are_forwarded_to_the_typed_request() {
        let command = UpdateTopicSubCommand::try_parse_from([
            "updateTopic",
            "-t",
            "TestTopic",
            "-c",
            "DefaultCluster",
            "-a",
            "+message.type=FIFO,-obsolete",
        ])
        .unwrap();

        let request = command.request().unwrap();
        assert_eq!(
            request.config().attributes.get("+message.type"),
            Some(&"FIFO".to_string())
        );
        assert_eq!(request.config().attributes.get("-obsolete"), Some(&String::new()));
    }
}
