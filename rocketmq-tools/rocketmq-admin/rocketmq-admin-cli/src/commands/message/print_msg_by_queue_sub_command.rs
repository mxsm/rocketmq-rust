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
use rocketmq_model::message::StoredMessage;

use crate::commands::CommandExecute;
use rocketmq_admin_core::client_adapter::services::message::MessagePullEvent;
use rocketmq_admin_core::client_adapter::services::message::MessageService;
use rocketmq_admin_core::client_adapter::services::message::PrintMessagesByQueueRequest;

#[derive(Debug, Clone, Parser)]
pub struct PrintMsgByQueueSubCommand {
    #[arg(short = 't', long = "topic", required = true, help = "Topic name")]
    topic: String,

    #[arg(short = 'a', long = "brokerName", required = true, help = "Broker name")]
    broker_name: String,

    #[arg(short = 'i', long = "queueId", required = true, help = "Queue id")]
    queue_id: i32,

    #[arg(
        short = 'c',
        long = "charsetName",
        required = false,
        default_value = "UTF-8",
        value_parser = super::parse_charset,
        help = "CharsetName(eg: UTF-8, GBK)"
    )]
    charset_name: String,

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
        short = 'p',
        long = "print",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        value_name = "BOOL",
        help = "Print messages"
    )]
    print_msg: bool,

    #[arg(
        short = 'd',
        long = "printBody",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        value_name = "BOOL",
        help = "Print message bodies"
    )]
    print_body: bool,

    #[arg(
        short = 'f',
        long = "calculate",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        value_name = "BOOL",
        help = "Calculate counts by tag"
    )]
    calculate_by_tag: bool,
}

impl CommandExecute for PrintMsgByQueueSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let request = PrintMessagesByQueueRequest::try_new(
            self.topic.clone(),
            self.broker_name.clone(),
            self.queue_id,
            self.sub_expression.clone(),
            self.begin_timestamp,
            self.end_timestamp,
            self.print_msg,
            self.calculate_by_tag,
        )?;
        let charset_name = self.charset_name.trim().to_string();
        let print_body = self.print_body;

        MessageService::print_messages_by_queue_by_request_with_credentials(
            request,
            credentials,
            client_runtime,
            |event| {
                match event {
                    MessagePullEvent::Messages { messages, .. } => print_messages(&messages, &charset_name, print_body),
                    MessagePullEvent::PullError { error } => eprintln!("Pull message error: {}", error),
                    MessagePullEvent::TagCounts(tag_counts) => print_calculate_by_tag(tag_counts),
                    _ => {}
                }
                Ok(())
            },
        )
        .await
    }
}

fn print_calculate_by_tag(tag_counts: Vec<(String, i64)>) {
    for (tag, count) in tag_counts {
        println!("Tag: {:<30} Count: {}", tag, count);
    }
}

fn print_messages(msgs: &[StoredMessage], charset_name: &str, print_body: bool) {
    for msg in msgs {
        let body_str = if print_body {
            if let Some(body) = msg.body() {
                super::decode_message_body(body, charset_name)
            } else {
                "EMPTY".to_string()
            }
        } else {
            "NOT PRINT BODY".to_string()
        };
        let msg_ref: &StoredMessage = msg;
        println!("MSGID: {} {:?} BODY: {}", msg.offset_msg_id(), msg_ref, body_str);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates_charset_name() {
        let parse = |charset| {
            PrintMsgByQueueSubCommand::try_parse_from([
                "printMsgByQueue",
                "-t",
                "test",
                "-a",
                "broker-a",
                "-i",
                "0",
                "-c",
                charset,
            ])
        };
        let command = parse("GBK").unwrap();
        assert_eq!(command.charset_name, "GBK");
        // Unsupported charsets are rejected at argument parsing time.
        let error = parse("not-a-charset").unwrap_err();
        assert!(error.to_string().contains("Unsupported charset"));
    }
}
