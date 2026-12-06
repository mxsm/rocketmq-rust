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

use super::print_body::PrintCharset;
use super::print_body::print_messages;
use clap::ArgAction;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use rocketmq_admin_core::client_adapter::services::message::MessagePullEvent;
use rocketmq_admin_core::client_adapter::services::message::MessageService;
use rocketmq_admin_core::client_adapter::services::message::PrintMessagesRequest;

#[derive(Debug, Clone, Parser)]
pub struct PrintMessageSubCommand {
    #[arg(short = 't', long = "topic", required = true, help = "topic name")]
    topic: String,

    #[arg(
        short = 'c',
        long = "charsetName",
        default_value = "UTF-8",
        value_parser = PrintCharset::parse,
        help = "Message body charset (UTF-8, GBK, ISO-8859-1, ASCII)"
    )]
    charset_name: PrintCharset,

    #[arg(
        short = 's',
        long = "subExpression",
        required = false,
        default_value = "*",
        help = "Subscribe Expression(eg: TagA || TagB)"
    )]
    sub_expression: String,

    #[arg(
        short = 'b',
        long = "beginTimestamp",
        value_parser = super::parse_print_timestamp,
        required = false,
        help = "Begin timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"
    )]
    begin_timestamp: Option<u64>,

    #[arg(
        short = 'e',
        long = "endTimestamp",
        value_parser = super::parse_print_timestamp,
        required = false,
        help = "End timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"
    )]
    end_timestamp: Option<u64>,

    #[arg(
        short = 'd',
        long = "printBody",
        required = false,
        default_value_t = true,
        action = ArgAction::Set,
        help = "Print body. eg: true | false(default true)"
    )]
    print_body: bool,

    #[arg(
        short = 'l',
        long = "lmqParentTopic",
        required = false,
        help = "Lmq parent topic, lmq is used to find the route"
    )]
    lmq_parent_topic: Option<String>,
}

impl CommandExecute for PrintMessageSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = PrintMessagesRequest::try_new(
            self.topic.clone(),
            self.sub_expression.clone(),
            self.begin_timestamp,
            self.end_timestamp,
            self.lmq_parent_topic.clone(),
        )?;
        let print_body = self.print_body;

        MessageService::print_messages_by_request_with_credentials(request, credentials, client_runtime, |event| {
            match event {
                MessagePullEvent::QueueRange {
                    mq,
                    min_offset,
                    max_offset,
                } => println!("minOffset={}, maxOffset={}, {}", min_offset, max_offset, mq),
                MessagePullEvent::Messages { messages, .. } => print_messages(&messages, self.charset_name, print_body),
                MessagePullEvent::NoMatched { mq, status, offset } => {
                    println!("{} no matched msg. status={:?}, offset={}", mq, status, offset)
                }
                MessagePullEvent::Finished { mq, status, offset } => {
                    println!("{} print msg finished. status={:?}, offset={}", mq, status, offset)
                }
                MessagePullEvent::PullError { error } => eprintln!("Pull message error: {}", error),
                MessagePullEvent::Separator => println!("--------------------------------------------------------"),
                _ => {}
            }
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Local, TimeZone};

    use super::*;

    #[test]
    fn parses_print_time_bounds_and_rejects_invalid_dates() {
        let parse = |end| PrintMessageSubCommand::try_parse_from(["printMsg", "-t", "test", "-b", "0", "-e", end]);
        let command = parse("2025-01-02#03:04:05:123").unwrap();
        let expected = Local
            .with_ymd_and_hms(2025, 1, 2, 3, 4, 5)
            .single()
            .unwrap()
            .timestamp_millis()
            + 123;
        assert_eq!(command.begin_timestamp, Some(0));
        assert_eq!(command.end_timestamp, Some(expected as u64));
        assert!(parse("invalid").is_err());
    }
}
