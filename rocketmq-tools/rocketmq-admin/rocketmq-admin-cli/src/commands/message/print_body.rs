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

use std::borrow::Cow;

use clap::ValueEnum;
use rocketmq_model::message::StoredMessage;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(super) enum PrintCharset {
    #[value(name = "UTF-8", alias = "UTF8")]
    Utf8,
    #[value(name = "GBK")]
    Gbk,
    #[value(name = "ISO-8859-1", aliases = ["latin1", "latin-1"])]
    Latin1,
    #[value(name = "ASCII", alias = "US-ASCII")]
    Ascii,
}

impl PrintCharset {
    pub(super) fn parse(value: &str) -> Result<Self, String> {
        Self::from_str(value.trim(), true)
    }

    fn body(self, bytes: Option<&[u8]>, print: bool) -> Cow<'_, str> {
        if !print {
            return Cow::Borrowed("NOT PRINT BODY");
        }
        let Some(bytes) = bytes else {
            return Cow::Borrowed("EMPTY");
        };

        let decoded = match self {
            Self::Ascii if !bytes.is_ascii() => None,
            Self::Utf8 | Self::Ascii => std::str::from_utf8(bytes).ok().map(Cow::Borrowed),
            Self::Gbk => decode_gbk(bytes),
            Self::Latin1 => Some(Cow::Owned(bytes.iter().copied().map(char::from).collect())),
        };
        decoded.unwrap_or(Cow::Borrowed("BINARY"))
    }
}

fn decode_gbk(bytes: &[u8]) -> Option<Cow<'_, str>> {
    // encoding_rs uses the GB18030 decoder for GBK, so validate the narrower GBK byte ranges first.
    let mut remaining = bytes;
    while !remaining.is_empty() {
        remaining = match remaining {
            [0x00..=0x7f, rest @ ..] | [0x81..=0xfe, 0x40..=0x7e | 0x80..=0xfe, rest @ ..] => rest,
            _ => return None,
        };
    }
    encoding_rs::GBK.decode_without_bom_handling_and_without_replacement(bytes)
}

pub(super) fn print_messages(messages: &[StoredMessage], charset: PrintCharset, print_body: bool) {
    for msg in messages {
        let body = charset.body(msg.body().map(AsRef::as_ref), print_body);
        println!("MSGID: {} {:?} BODY: {}", msg.offset_msg_id(), msg, body);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_the_selected_charset_and_preserves_binary_fallback() {
        let gbk = PrintCharset::parse(" gbk ").unwrap();
        assert_eq!(gbk.body(Some(&[0xd6, 0xd0, 0xce, 0xc4]), true), "中文");
        assert_eq!(gbk.body(Some(&[0x31, 0xd6, 0xd0, 0x30]), true), "1中0");
        assert_eq!(gbk.body(Some(&[0x81, 0x30, 0x81, 0x30]), true), "BINARY");
        assert_eq!(gbk.body(Some(&[0x80]), true), "BINARY");
        assert_eq!(gbk.body(Some(&[0x81]), true), "BINARY");
        assert_eq!(PrintCharset::Latin1.body(Some(b"caf\xe9"), true), "café");
        assert_eq!(PrintCharset::Ascii.body(Some(&[0xe9]), true), "BINARY");
        assert_eq!(PrintCharset::Utf8.body(Some(&[0xff]), true), "BINARY");
        assert_eq!(PrintCharset::Utf8.body(Some(b""), true), "");
        assert_eq!(PrintCharset::Utf8.body(None, true), "EMPTY");
        assert_eq!(gbk.body(Some(b"skip"), false), "NOT PRINT BODY");
    }
}
