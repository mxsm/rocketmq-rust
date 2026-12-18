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

use cheetah_string::CheetahString;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::message::UserKey;
use rocketmq_protocol::common::message::message_decoder::validate_message_id;

use super::format_message_timestamp;
use crate::commands::CommandExecute;
use crate::commands::CommonArgs;
use crate::ui::prompt::{confirm_or_proceed, prompt_label};
use rocketmq_admin_core::client_adapter::services::message::MessageDelivery;
use rocketmq_admin_core::client_adapter::services::message::MessageIdLookupStatus;
use rocketmq_admin_core::client_adapter::services::message::MessageService;
use rocketmq_admin_core::client_adapter::services::message::QueryMessageByIdRequest;

const DEFAULT_TIMEOUT_MS: u64 = 3000;

#[derive(Debug, Clone, Parser)]
pub struct QueryMsgByIdSubCommand {
    #[arg(
        short = 'i',
        long = "messageId",
        visible_alias = "msgId",
        value_delimiter = ',',
        required = true,
        action = clap::ArgAction::Append,
        help = "Physical message IDs (32 or 56 hex digits). Repeat -i or use commas."
    )]
    message_ids: Vec<String>,

    #[arg(
        short = 't',
        long = "topic",
        help = "Topic name. Required for cluster selection, direct delivery and resending."
    )]
    topic: Option<String>,

    #[arg(
        short = 'p',
        long = "printBody",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        default_value_t = true,
        help = "Whether to print message body"
    )]
    print_body: bool,

    #[arg(
        short = 'f',
        long = "bodyFormat",
        visible_alias = "charset",
        default_value = "UTF-8",
        help = "Decode the body as UTF-8, ASCII, ISO-8859-1, GBK or another supported encoding"
    )]
    charset: String,

    #[arg(
        short = 'c',
        long = "cluster",
        requires = "topic",
        help = "Restrict IDs to a cluster. For an LMQ, specify its parent topic. Resend targets only the selected LMQ."
    )]
    cluster: Option<String>,

    #[arg(
        short = 'g',
        long = "consumerGroup",
        requires_all = ["client_id", "topic"],
        conflicts_with = "send_message",
        help = "Push consumer group for direct delivery with -d"
    )]
    consumer_group: Option<String>,

    #[arg(
        short = 'd',
        long = "clientId",
        requires_all = ["consumer_group", "topic"],
        help = "Deliver directly to this online push client with -g"
    )]
    client_id: Option<String>,

    #[arg(
        short = 's',
        long = "sendMessage",
        action = clap::ArgAction::Set,
        help = "Pass true to resend to the original topic. Explicit false does nothing."
    )]
    send_message: Option<bool>,

    #[arg(
        short = 'u',
        long = "unitName",
        requires = "send_message",
        help = "Producer unit for resending (-s true)"
    )]
    unit_name: Option<String>,

    #[arg(
        short = 'T',
        long = "timeout",
        default_value_t = DEFAULT_TIMEOUT_MS,
        help = "Query timeout in milliseconds"
    )]
    timeout: u64,

    #[command(flatten)]
    common_args: CommonArgs,
}

struct MessageOutputConfig<'a> {
    charset: &'a str,
    print_body: bool,
    broker_addr: &'a str,
    query_time_ms: u64,
}

impl QueryMsgByIdSubCommand {
    fn delivery(&self) -> CanonicalResult<Option<MessageDelivery>> {
        let nonblank = |value: &str| {
            let value = value.trim();
            if value.is_empty() {
                Err(crate::errors::argument_invalid(
                    "delivery requires nonblank option values",
                ))
            } else {
                Ok(value.to_owned())
            }
        };
        match (
            &self.consumer_group,
            &self.client_id,
            self.send_message,
            &self.unit_name,
        ) {
            (Some(group), Some(client), None, None) => Ok(Some(MessageDelivery::Direct {
                consumer_group: nonblank(group)?,
                client_id: nonblank(client)?,
            })),
            (None, None, Some(true), unit) => Ok(Some(MessageDelivery::Resend {
                unit_name: unit.as_deref().map(nonblank).transpose()?,
            })),
            (None, None, None, None) => Ok(None),
            _ => Err(crate::errors::argument_invalid(
                "select either direct delivery or resend",
            )),
        }
    }

    fn delivery_scope(&self, delivery: &MessageDelivery) -> CanonicalResult<String> {
        let topic = self
            .topic
            .as_deref()
            .map(str::trim)
            .filter(|topic| !topic.is_empty())
            .ok_or_else(|| crate::errors::argument_invalid("delivery requires a topic"))?;
        let mut scope = if let [id] = self.message_ids.as_slice() {
            format!("message {} from topic {}", prompt_label(id.trim()), prompt_label(topic))
        } else {
            format!("{} messages from topic {}", self.message_ids.len(), prompt_label(topic))
        };
        if let Some(cluster) = &self.cluster {
            scope.push_str(&format!(" via {}", prompt_label(cluster.trim())));
        }
        match delivery {
            MessageDelivery::Direct {
                consumer_group,
                client_id,
            } => scope.push_str(&format!(
                " to client {} in group {}",
                prompt_label(client_id),
                prompt_label(consumer_group)
            )),
            MessageDelivery::Resend { unit_name } => {
                scope.push_str(" to the same topic");
                if let Some(unit) = unit_name {
                    scope.push_str(&format!(" using unit {}", prompt_label(unit)));
                }
            }
        }
        Ok(scope)
    }

    fn is_system_property(key: &str) -> bool {
        // Retain the two transaction metadata names historically grouped by this command.
        UserKey::is_reserved(key) || matches!(key, "TRANSACTION_PREPARED" | "TRANSACTION_STATE")
    }

    fn print_basic_info(msg: &StoredMessage, broker_addr: &str) {
        println!("Basic Information:");
        println!("  Topic: {}", msg.topic());
        println!("  Broker Address: {}", broker_addr);
        println!("  Queue ID: {}", msg.queue_id());
        println!("  Queue Offset: {}", msg.queue_offset());
        println!("  Physical Offset: {}", msg.meta.commit_log_offset);
        println!("  Message Size: {} bytes", msg.store_size());
        if let Some(body) = msg.body() {
            println!("  Body Size: {} bytes", body.len());
        }
    }

    fn print_timestamps(msg: &StoredMessage) {
        println!("Timestamps:");
        println!("  Born Time: {}", format_message_timestamp(msg.born_timestamp()));
        println!("  Store Time: {}", format_message_timestamp(msg.store_timestamp()));
        let time_diff = msg.store_timestamp() - msg.born_timestamp();
        println!("  Time Difference: {} ms", time_diff);
    }

    fn print_hosts(msg: &StoredMessage) {
        println!("Hosts:");
        println!(
            "  Born Host: {} (Producer)",
            std::net::SocketAddr::from(msg.meta.born_host)
        );
        println!(
            "  Store Host: {} (Broker)",
            std::net::SocketAddr::from(msg.meta.store_host)
        );
    }

    fn print_metadata(msg: &StoredMessage) {
        println!("Message Metadata:");
        let uniq_key_key = CheetahString::from_static_str(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX);
        if let Some(uniq_key) = msg.property(&uniq_key_key) {
            println!("  Unique Key: {}", uniq_key);
        }
        if let Some(tags) = msg.tags() {
            println!("  Tags: {}", tags);
        }
        if let Some(keys) = msg.keys() {
            println!("  Keys: {}", keys.split_whitespace().collect::<Vec<_>>().join(", "));
        }
        println!("  System Flag: {}", msg.meta.sys_flag.bits());
        println!("  Body CRC: {}", msg.meta.body_crc);
        println!("  Reconsume Times: {}", msg.reconsume_times());

        let prepared_tx_offset = msg.meta.prepared_transaction_offset;
        if prepared_tx_offset > 0 {
            println!("  Prepared Transaction: true (offset: {})", prepared_tx_offset);
        } else {
            println!("  Prepared Transaction: false");
        }

        let delay_level_key = CheetahString::from_static_str(MessageConst::PROPERTY_DELAY_TIME_LEVEL);
        if let Some(delay_level) = msg.property(&delay_level_key) {
            println!("  Delay Level: {}", delay_level);
        }

        let tx_state_key = CheetahString::from_static_str("TRANSACTION_STATE");
        if let Some(tx_state) = msg.property(&tx_state_key) {
            println!("  Transaction State: {}", tx_state);
        }
    }

    fn print_properties(msg: &StoredMessage) {
        let properties = msg.properties();
        if properties.iter().next().is_none() {
            return;
        }

        let (user_props, system_props): (Vec<_>, Vec<_>) =
            properties.iter().partition(|(key, _)| !Self::is_system_property(key));

        if !user_props.is_empty() {
            println!("Properties (User):");
            for (key, value) in user_props {
                println!("  {}: {}", key, value);
            }
            println!();
        }

        if !system_props.is_empty() {
            println!("Properties (System):");
            for (key, value) in system_props {
                println!("  {}: {}", key, value);
            }
            println!();
        }
    }

    fn is_utf8_charset(charset: &str) -> bool {
        charset.eq_ignore_ascii_case("utf-8") || charset.eq_ignore_ascii_case("utf8")
    }

    fn is_supported_charset(charset: &str) -> bool {
        Self::is_utf8_charset(charset)
            || charset.eq_ignore_ascii_case("ascii")
            || charset.eq_ignore_ascii_case("iso-8859-1")
            || charset.eq_ignore_ascii_case("latin1")
            || charset.eq_ignore_ascii_case("latin-1")
            || encoding_rs::Encoding::for_label_no_replacement(charset.as_bytes()).is_some()
    }

    fn decode_body_with_charset(body: &[u8], charset: &str) -> Result<String, String> {
        if Self::is_utf8_charset(charset) {
            return std::str::from_utf8(body)
                .map(|s| s.to_string())
                .map_err(|_| "Invalid UTF-8 sequence".to_string());
        }

        if charset.eq_ignore_ascii_case("iso-8859-1")
            || charset.eq_ignore_ascii_case("latin1")
            || charset.eq_ignore_ascii_case("latin-1")
        {
            return Ok(body.iter().map(|&b| b as char).collect());
        }

        if charset.eq_ignore_ascii_case("ascii") || charset.eq_ignore_ascii_case("US-ASCII") {
            return body
                .iter()
                .map(|&b| {
                    if b.is_ascii() {
                        Ok(b as char)
                    } else {
                        Err(format!("Non-ASCII byte: {:02X}", b))
                    }
                })
                .collect::<Result<String, String>>();
        }

        if let Some(encoding) = encoding_rs::Encoding::for_label_no_replacement(charset.as_bytes()) {
            return encoding
                .decode_without_bom_handling_and_without_replacement(body)
                .map(|decoded| decoded.into_owned())
                .ok_or_else(|| "Invalid encoded message body".to_owned());
        }
        std::str::from_utf8(body)
            .map(str::to_owned)
            .map_err(|_| "Unsupported charset".to_owned())
    }

    fn print_body(msg: &StoredMessage, charset: &str, print_body: bool) {
        if !print_body {
            println!("Message Body: <Not printed>");
            return;
        }

        if let Some(body) = msg.body() {
            println!("Message Body ({}):", charset);
            println!("{}", "-".repeat(50));

            match Self::decode_body_with_charset(body, charset) {
                Ok(body_str) => {
                    if body_str.is_empty() {
                        println!("<Empty body>");
                    } else {
                        println!("{}", body_str);
                    }
                }
                Err(_) => Self::print_hex_dump(body),
            }
            println!("{}", "-".repeat(50));
        } else {
            println!("Message Body: <Empty>");
        }
    }

    fn print_hex_dump(data: &[u8]) {
        const BYTES_PER_LINE: usize = 16;
        println!("<Binary data: {} bytes>", data.len());
        println!("Hex dump:");
        for (i, chunk) in data.chunks(BYTES_PER_LINE).enumerate() {
            let offset = i * BYTES_PER_LINE;
            let hex: String = chunk.iter().map(|b| format!("{:02X} ", b)).collect();
            let ascii: String = chunk
                .iter()
                .map(|b| {
                    if b.is_ascii_graphic() || *b == b' ' {
                        *b as char
                    } else {
                        '.'
                    }
                })
                .collect();
            println!("{:08X}: {:<48} {}", offset, hex, ascii);
        }
    }

    fn print_message_not_found(msg_id: &str, query_time_ms: u64, reason: &str) {
        println!("Message Query Result");
        println!("====================");
        println!();
        println!("Message ID: {}", msg_id);
        println!();
        println!("Message Found: false");
        println!("Reason: {}", reason);
        println!("Query Time: {} ms", query_time_ms);
        println!();
        println!("Possible causes:");
        println!("  - Message has been deleted or compacted");
        println!("  - Message ID is incorrect");
        println!("  - Broker is unreachable");
    }

    fn print_message_info(msg: &StoredMessage, config: &MessageOutputConfig<'_>) {
        println!("Message Query Result");
        println!("====================");
        println!();
        println!("Message ID: {}", msg.offset_msg_id());
        println!();
        Self::print_basic_info(msg, config.broker_addr);
        println!();
        Self::print_timestamps(msg);
        println!();
        Self::print_hosts(msg);
        println!();
        Self::print_metadata(msg);
        println!();
        Self::print_properties(msg);
        Self::print_body(msg, config.charset, config.print_body);
        println!();
        println!("Query Time: {} ms", config.query_time_ms);
        println!("Message Found: true");
    }
}

impl CommandExecute for QueryMsgByIdSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        if self.message_ids.is_empty() {
            return Err(crate::errors::argument_invalid(
                "At least one message ID is required".to_string(),
            ));
        }

        for msg_id in &self.message_ids {
            validate_message_id(msg_id).map_err(crate::errors::argument_invalid)?;
        }

        // Java treats an explicit false as a no-op. Falling through to the
        // lookup path here could disclose a body in a delivery script.
        if self.send_message == Some(false) {
            return Ok(());
        }
        if !Self::is_supported_charset(&self.charset) {
            return Err(crate::errors::argument_invalid("unsupported body encoding"));
        }
        let mut request = QueryMessageByIdRequest::try_new(self.message_ids.clone(), self.topic.clone(), self.timeout)?
            .with_optional_namesrv_addr(self.common_args.namesrv_addr.clone());
        if let Some(cluster) = &self.cluster {
            request = request.with_cluster(cluster.as_str())?;
        }
        if let Some(delivery) = self.delivery()? {
            let scope = self.delivery_scope(&delivery)?;
            let (verb, success) = match &delivery {
                MessageDelivery::Direct { .. } => ("Deliver", "CR_SUCCESS"),
                MessageDelivery::Resend { .. } => ("Resend", "SEND_OK"),
            };
            if !confirm_or_proceed(&client_runtime, verb, scope, self.common_args.skip_confirm).await? {
                return Ok(());
            }
            MessageService::deliver_message_by_id_with_credentials(request, delivery, credentials, client_runtime)
                .await?;
            let count = self.message_ids.len();
            let noun = if count == 1 { "message" } else { "messages" };
            println!("{success} ({count} {noun})");
            return Ok(());
        }
        let result = MessageService::query_message_by_id_by_request_with_credentials(
            request,
            credentials,
            client_runtime.clone(),
        )
        .await?;

        let total_count = result.entries.len();
        for (index, entry) in result.entries.iter().enumerate() {
            if total_count > 1 {
                println!();
                println!(
                    "{}Message {} of {}{}",
                    "=".repeat(20),
                    index + 1,
                    total_count,
                    "=".repeat(20)
                );
                println!();
            }

            match &entry.outcome {
                MessageIdLookupStatus::Found {
                    message,
                    broker_addr,
                    query_time_ms,
                } => {
                    let config = MessageOutputConfig {
                        charset: &self.charset,
                        print_body: self.print_body,
                        broker_addr,
                        query_time_ms: *query_time_ms,
                    };
                    Self::print_message_info(message.as_ref(), &config);
                }
                MessageIdLookupStatus::NotFound { reason, query_time_ms } => {
                    Self::print_message_not_found(entry.message_id.as_str(), *query_time_ms, reason)
                }
                MessageIdLookupStatus::Failed { .. } => {}
                MessageIdLookupStatus::TimedOut => {
                    eprintln!("Query timed out for message {}", index + 1);
                }
            }
        }

        if total_count > 1 {
            println!();
            println!("{}Summary{}", "=".repeat(20), "=".repeat(20));
            println!("Total: {} messages", total_count);
            println!("Success: {}", result.success_count());
            println!("Failed: {}", result.failure_count());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_print_body_override_and_preserves_default() {
        let args = ["queryMsgById", "-i", "AC11000100002A9F0000000000000001"];
        let parse = |options: &[&str]| {
            QueryMsgByIdSubCommand::try_parse_from(args.iter().chain(options))
                .unwrap()
                .print_body
        };
        assert!(parse(&[]));
        assert!(parse(&["-p"]));
        assert!(!parse(&["--printBody", "false"]));
    }

    #[test]
    fn test_validate_message_id_valid_ipv4() {
        let result = validate_message_id("AC11000100002A9F0000000000000001");
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_message_id_valid_ipv6() {
        let result = validate_message_id("20010db800000000000000000000000100002A9F0000000000000001");
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_message_id_empty() {
        let result = validate_message_id("");
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.contains("empty"));
        }
    }

    #[test]
    fn test_validate_message_id_invalid_length() {
        let result = validate_message_id("AC11000100002A9F");
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.contains("Invalid message ID length"));
        }
    }

    #[test]
    fn test_validate_message_id_invalid_chars() {
        let result = validate_message_id("GH11000100002A9F0000000000000001");
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.contains("hexadecimal") || e.contains("Invalid"));
        }
    }

    #[test]
    fn test_validate_message_id_with_whitespace() {
        let result = validate_message_id("  AC11000100002A9F0000000000000001  ");
        assert!(result.is_ok());
    }

    #[test]
    fn test_format_timestamp_valid() {
        let result = format_message_timestamp(1708337445123);
        assert!(!result.is_empty());
        assert!(!result.contains("N/A"));
    }

    #[test]
    fn test_format_timestamp_zero() {
        let result = format_message_timestamp(0);
        assert_eq!(result, "N/A");
    }

    #[test]
    fn test_format_timestamp_negative() {
        let result = format_message_timestamp(-1);
        assert_eq!(result, "N/A");
    }

    #[test]
    fn test_is_system_property() {
        assert!(QueryMsgByIdSubCommand::is_system_property("MIN_OFFSET"));
        assert!(QueryMsgByIdSubCommand::is_system_property("MAX_OFFSET"));
        assert!(QueryMsgByIdSubCommand::is_system_property("UNIQ_KEY"));
        assert!(QueryMsgByIdSubCommand::is_system_property("WAIT"));
        assert!(QueryMsgByIdSubCommand::is_system_property("CLUSTER"));
        assert!(QueryMsgByIdSubCommand::is_system_property("CONSUME_START_TIME"));
        assert!(QueryMsgByIdSubCommand::is_system_property("TRANSACTION_PREPARED"));
        assert!(QueryMsgByIdSubCommand::is_system_property("TRANSACTION_STATE"));
        assert!(QueryMsgByIdSubCommand::is_system_property("DELAY"));
        assert!(QueryMsgByIdSubCommand::is_system_property("KEYS"));
        assert!(QueryMsgByIdSubCommand::is_system_property("TAGS"));
        assert!(QueryMsgByIdSubCommand::is_system_property("TRAN_MSG"));
        assert!(QueryMsgByIdSubCommand::is_system_property(
            "CHECK_IMMUNITY_TIME_IN_SECONDS"
        ));
        assert!(!QueryMsgByIdSubCommand::is_system_property("WAIT_REASON"));
        assert!(!QueryMsgByIdSubCommand::is_system_property("CLUSTER_REGION"));
        assert!(!QueryMsgByIdSubCommand::is_system_property("TRANSACTION_STATE_HINT"));
        assert!(!QueryMsgByIdSubCommand::is_system_property("custom_key"));
        assert!(!QueryMsgByIdSubCommand::is_system_property("orderType"));
    }

    fn sample_message(body: Option<bytes::Bytes>) -> StoredMessage {
        StoredMessage {
            topic: "test_topic".into(),
            body,
            meta: rocketmq_model::message::StoreMeta {
                store_size: 128,
                queue_offset: 12345,
                born_timestamp: 1708337445123,
                born_host: rocketmq_model::message::HostAddr::V4([192, 168, 1, 100], 54321),
                store_timestamp: 1708337445125,
                store_host: rocketmq_model::message::HostAddr::V4([192, 168, 1, 10], 10911),
                commit_log_offset: 123456789,
                body_crc: 12345,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn test_print_message_info() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        let broker_addr = "192.168.1.10:10911";
        let config = MessageOutputConfig {
            charset: "UTF-8",
            print_body: true,
            broker_addr,
            query_time_ms: 12,
        };
        QueryMsgByIdSubCommand::print_message_info(&msg, &config);
    }

    #[test]
    fn test_print_message_info_without_body() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        let broker_addr = "192.168.1.10:10911";
        let config = MessageOutputConfig {
            charset: "UTF-8",
            print_body: false,
            broker_addr,
            query_time_ms: 15,
        };
        QueryMsgByIdSubCommand::print_message_info(&msg, &config);
    }

    #[test]
    fn test_print_basic_info() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_basic_info(&msg, "192.168.1.10:10911");
    }

    #[test]
    fn test_print_timestamps() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_timestamps(&msg);
    }

    #[test]
    fn test_print_hosts() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_hosts(&msg);
    }

    #[test]
    fn test_print_metadata() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_metadata(&msg);
    }

    #[test]
    fn test_print_body_with_valid_utf8() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_body(&msg, "UTF-8", true);
    }

    #[test]
    fn test_print_body_binary() {
        let msg = sample_message(Some(bytes::Bytes::from(vec![0x00, 0xFF, 0xAB, 0xCD])));
        QueryMsgByIdSubCommand::print_body(&msg, "UTF-8", true);
    }

    #[test]
    fn test_print_body_disabled() {
        let msg = sample_message(Some(bytes::Bytes::from_static(b"test message body")));
        QueryMsgByIdSubCommand::print_body(&msg, "UTF-8", false);
    }

    #[test]
    fn test_is_utf8_charset() {
        assert!(QueryMsgByIdSubCommand::is_utf8_charset("UTF-8"));
        assert!(QueryMsgByIdSubCommand::is_utf8_charset("utf-8"));
        assert!(QueryMsgByIdSubCommand::is_utf8_charset("UTF8"));
        assert!(QueryMsgByIdSubCommand::is_utf8_charset("utf8"));
        assert!(!QueryMsgByIdSubCommand::is_utf8_charset("GBK"));
        assert!(!QueryMsgByIdSubCommand::is_utf8_charset("ISO-8859-1"));
    }

    #[test]
    fn test_decode_body_with_charset_utf8() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "UTF-8");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");
    }

    #[test]
    fn test_decode_body_with_charset_utf8_case_insensitive() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "utf-8");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");

        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "utf8");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");
    }

    #[test]
    fn test_decode_body_with_charset_iso_8859_1() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "ISO-8859-1");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");
    }

    #[test]
    fn test_decode_body_with_charset_latin1() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "latin1");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");
    }

    #[test]
    fn test_decode_body_with_charset_ascii() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "ASCII");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Hello, World!");
    }

    #[test]
    fn test_decode_body_with_charset_unsupported() {
        let body = b"Hello, World!";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "invalid-charset");
        assert!(result.is_ok());
    }

    #[test]
    fn test_decode_body_with_empty_body() {
        let body: &[u8] = b"";
        let result = QueryMsgByIdSubCommand::decode_body_with_charset(body, "UTF-8");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "");
    }

    #[test]
    fn test_print_message_not_found() {
        QueryMsgByIdSubCommand::print_message_not_found(
            "AC11000100002A9F0000000000000001",
            15,
            "Message not found in broker",
        );
    }

    #[test]
    fn test_print_body_with_iso_8859_1_charset() {
        let iso_bytes = vec![0x48, 0x65, 0x6C, 0x6C, 0x6F]; // "Hello" in ISO-8859-1
        let msg = sample_message(Some(bytes::Bytes::from(iso_bytes)));
        QueryMsgByIdSubCommand::print_body(&msg, "ISO-8859-1", true);
    }

    #[test]
    fn test_print_body_with_empty_body() {
        let msg = sample_message(None);
        QueryMsgByIdSubCommand::print_body(&msg, "UTF-8", true);
    }
}
