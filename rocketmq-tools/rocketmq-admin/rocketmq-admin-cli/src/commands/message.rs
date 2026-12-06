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

pub mod check_msg_send_rt_sub_command;
pub mod consume_message_sub_command;
pub mod decode_message_id_sub_command;
pub mod dump_compaction_log_sub_command;
pub mod print_message_sub_command;
pub mod print_msg_by_queue_sub_command;
pub mod query_msg_by_id_sub_command;
pub mod query_msg_by_key_sub_command;
pub mod query_msg_by_offset_sub_command;
pub mod query_msg_by_unique_key_sub_command;
pub mod query_msg_trace_by_id_sub_command;
pub mod send_message_sub_command;

use chrono::Local;
use chrono::TimeZone;
use clap::Subcommand;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_runtime::common::time_utils::YYYY_MM_DD_HH_MM_SS_SSS;
use rocketmq_runtime::common::time_utils::parse_date_to_millis;

use crate::commands::CommandExecute;
use crate::commands::message::check_msg_send_rt_sub_command::CheckMsgSendRTSubCommand;
use crate::commands::message::consume_message_sub_command::ConsumeMessageSubCommand;
use crate::commands::message::decode_message_id_sub_command::DecodeMessageIdSubCommand;
use crate::commands::message::dump_compaction_log_sub_command::DumpCompactionLogSubCommand;
use crate::commands::message::print_message_sub_command::PrintMessageSubCommand;
use crate::commands::message::print_msg_by_queue_sub_command::PrintMsgByQueueSubCommand;
use crate::commands::message::query_msg_by_id_sub_command::QueryMsgByIdSubCommand;
use crate::commands::message::query_msg_by_key_sub_command::QueryMsgByKeySubCommand;
use crate::commands::message::query_msg_by_offset_sub_command::QueryMsgByOffsetSubCommand;
use crate::commands::message::query_msg_by_unique_key_sub_command::QueryMsgByUniqueKeySubCommand;
use crate::commands::message::query_msg_trace_by_id_sub_command::QueryMsgTraceByIdSubCommand;
use crate::commands::message::send_message_sub_command::SendMessageSubCommand;

fn format_message_timestamp(timestamp: i64) -> String {
    if timestamp <= 0 {
        return "N/A".to_string();
    }
    let dt = Local.timestamp_millis_opt(timestamp);
    match dt {
        chrono::LocalResult::Single(dt) => dt.format(YYYY_MM_DD_HH_MM_SS_SSS).to_string(),
        _ => "N/A".to_string(),
    }
}

/// Validates a `--charsetName` value at argument parsing time.
/// Accepts any label supported by the WHATWG Encoding Standard (UTF-8, GBK,
/// ISO-8859-1, ...) and returns the label trimmed.
pub(super) fn parse_charset(value: &str) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err("charsetName must not be empty".to_string());
    }
    if encoding_rs::Encoding::for_label(value.as_bytes()).is_some() {
        Ok(value.to_string())
    } else {
        Err(format!("Unsupported charset: '{value}'"))
    }
}

/// Returns `true` when the label selects the ISO-8859-1 charset. The WHATWG
/// Encoding Standard maps `ISO-8859-1` to windows-1252, but the admin CLI
/// follows the Java tool behavior of decoding each byte as its Latin-1 code
/// point, so these labels need to be detected before label resolution.
fn is_latin1_label(label: &str) -> bool {
    let normalized: String = label
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect();
    matches!(normalized.as_str(), "iso88591" | "latin1" | "l1")
}

/// Validates that the body only contains ASCII bytes, two-byte GBK sequences
/// (lead byte `0x81..=0xFE`, trail byte `0x40..=0x7E` or `0x80..=0xFE`), or a
/// standalone `0x80` (Euro sign). Java's GBK decoder rejects the four-byte
/// GB18030 sequences that the WHATWG GBK decoder accepts, so those fall back
/// to `BINARY` here as well.
fn is_valid_gbk(body: &[u8]) -> bool {
    let mut i = 0;
    while i < body.len() {
        let lead = body[i];
        if lead == 0x80 {
            i += 1;
            continue;
        }
        if lead < 0x80 {
            i += 1;
            continue;
        }
        if !(0x81..=0xFE).contains(&lead) {
            return false;
        }
        match body.get(i + 1) {
            Some(&trail) if (0x40..=0x7E).contains(&trail) || (0x80..=0xFE).contains(&trail) => {
                i += 2;
            }
            _ => return false,
        }
    }
    true
}

/// Decodes a message body with the selected charset, falling back to
/// `BINARY` when the bytes are not valid for that charset.
///
/// - UTF-8 keeps the previous `std::str::from_utf8` behavior: no byte order
///   mark sniffing or stripping, and invalid bytes fall back to `BINARY`.
/// - ISO-8859-1 decodes byte for byte (unlike the WHATWG label, which
///   resolves to windows-1252).
/// - GBK additionally rejects four-byte GB18030 sequences, matching the
///   Java admin tools, so malformed input falls back to `BINARY`.
pub(super) fn decode_message_body(body: &[u8], charset_name: &str) -> String {
    let label = charset_name.trim();
    if is_latin1_label(label) {
        return body.iter().map(|&b| b as char).collect();
    }
    match encoding_rs::Encoding::for_label(label.as_bytes()) {
        Some(encoding) => {
            if encoding == encoding_rs::UTF_8 {
                return match std::str::from_utf8(body) {
                    Ok(text) => text.to_string(),
                    Err(_) => "BINARY".to_string(),
                };
            }
            if encoding == encoding_rs::GBK && !is_valid_gbk(body) {
                return "BINARY".to_string();
            }
            let (text, _, had_errors) = encoding.decode(body);
            if had_errors {
                "BINARY".to_string()
            } else {
                text.into_owned()
            }
        }
        None => "BINARY".to_string(),
    }
}

fn parse_print_timestamp(value: &str) -> Result<u64, String> {
    let value = value.trim();
    if let Ok(millis) = value.parse() {
        return Ok(millis);
    }
    parse_date_to_millis(value, YYYY_MM_DD_HH_MM_SS_SSS)
        .and_then(|millis| u64::try_from(millis).ok())
        .ok_or_else(|| format!("Expected non-negative milliseconds or yyyy-MM-dd#HH:mm:ss:SSS, got '{value}'"))
}

#[cfg(test)]
mod tests {
    use super::decode_message_body;
    use super::parse_charset;

    #[test]
    fn accepts_supported_charset_labels() {
        for charset in ["UTF-8", "utf8", "GBK", "gbk", "ISO-8859-1", "latin1"] {
            assert!(parse_charset(charset).is_ok(), "{charset} should be supported");
        }
        assert_eq!(parse_charset(" GBK ").unwrap(), "GBK");
    }

    #[test]
    fn rejects_unsupported_charset_labels() {
        assert!(parse_charset("").is_err());
        assert!(parse_charset("not-a-charset").is_err());
    }

    #[test]
    fn decodes_bodies_with_the_selected_charset() {
        // "中文" encoded as GBK.
        assert_eq!(decode_message_body(&[0xD6, 0xD0, 0xCE, 0xC4], "GBK"), "中文");
        // "café" encoded as ISO-8859-1, byte for byte (no windows-1252 remap).
        assert_eq!(decode_message_body(b"caf\xE9", "ISO-8859-1"), "café");
        assert_eq!(decode_message_body(&[0x80], "ISO-8859-1"), "\u{0080}");
        // UTF-8 round trip, empty body, and a kept byte order mark.
        assert_eq!(decode_message_body("café".as_bytes(), "UTF-8"), "café");
        assert_eq!(decode_message_body(&[], "UTF-8"), "");
        assert_eq!(decode_message_body(&[0xEF, 0xBB, 0xBF, b'A'], "UTF-8"), "\u{FEFF}A");
    }

    #[test]
    fn falls_back_to_binary_for_malformed_bodies() {
        // A UTF-16 BOM is not valid UTF-8, and the previous from_utf8
        // behavior must be kept (no BOM sniffing).
        assert_eq!(decode_message_body(&[0xFF, 0xFE, 0x41, 0x00], "UTF-8"), "BINARY");
        // GBK bytes are invalid UTF-8, and a truncated GBK sequence falls back
        // to BINARY.
        assert_eq!(decode_message_body(&[0xD6, 0xD0, 0xCE, 0xC4], "UTF-8"), "BINARY");
        assert_eq!(decode_message_body(&[0xD6, 0xD0, 0xCE], "GBK"), "BINARY");
        // Four-byte GB18030 sequences are rejected by Java's GBK decoder, so
        // they fall back to BINARY here as well.
        assert_eq!(decode_message_body(&[0x81, 0x30, 0x81, 0x30], "GBK"), "BINARY");
    }
}

#[derive(Subcommand)]
pub enum MessageCommands {
    #[command(
        name = "checkMsgSendRT",
        about = "Check message send response time.",
        long_about = None,
    )]
    CheckMsgSendRT(CheckMsgSendRTSubCommand),

    #[command(
        name = "consumeMessage",
        about = "Consume message.",
        long_about = None,
    )]
    ConsumeMessage(ConsumeMessageSubCommand),

    #[command(
        name = "decodeMessageId",
        about = "Decode unique message ID.",
        long_about = None,
    )]
    DecodeMessageId(DecodeMessageIdSubCommand),

    #[command(
        name = "dumpCompactionLog",
        about = "Parse compaction log to message.",
        long_about = None,
    )]
    DumpCompactionLog(DumpCompactionLogSubCommand),

    #[command(
        name = "printMsg",
        visible_alias = "printMessage",
        about = "Print Message Detail.",
        long_about = None,
    )]
    PrintMessage(PrintMessageSubCommand),

    #[command(
        name = "printMsgByQueue",
        about = "Print Message Detail by queueId.",
        long_about = None,
    )]
    PrintMsgByQueue(PrintMsgByQueueSubCommand),

    #[command(
        name = "queryMsgById",
        about = "Query message by message ID.",
        long_about = None,
    )]
    QueryMsgById(QueryMsgByIdSubCommand),
    #[command(
        name = "queryMsgByKey",
        about = "Query Message by Key.",
        long_about = None,
    )]
    QueryMsgByKey(QueryMsgByKeySubCommand),

    #[command(
        name = "queryMsgByOffset",
        about = "Query Message by offset.",
        long_about = None,
    )]
    QueryMsgByOffset(QueryMsgByOffsetSubCommand),

    #[command(
        name = "queryMsgByUniqueKey",
        about = "Query Message by Unique key.",
        long_about = None,
    )]
    QueryMsgByUniqueKey(QueryMsgByUniqueKeySubCommand),

    #[command(
        name = "queryMsgTraceById",
        visible_alias = "QueryMsgTraceById",
        about = "Query message trace by message ID.",
        long_about = None,
    )]
    QueryMsgTraceById(QueryMsgTraceByIdSubCommand),

    #[command(
        name = "sendMessage",
        about = "Send a message.",
        long_about = None,
    )]
    SendMessage(SendMessageSubCommand),
}

impl CommandExecute for MessageCommands {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        match self {
            MessageCommands::CheckMsgSendRT(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::ConsumeMessage(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::DecodeMessageId(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::DumpCompactionLog(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::PrintMessage(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::PrintMsgByQueue(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::QueryMsgById(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::QueryMsgByKey(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::QueryMsgByOffset(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::QueryMsgByUniqueKey(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::QueryMsgTraceById(value) => value.execute(credentials, client_runtime.clone()).await,
            MessageCommands::SendMessage(value) => value.execute(credentials, client_runtime.clone()).await,
        }
    }
}
