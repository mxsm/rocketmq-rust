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

//! Text representations of the producer and CommitLog identifiers of a stored message.

use std::fmt;

use super::HostAddr;
use crate::codec::upper_hex_pair;

/// Generates Java-compatible producer IDs using the process IP, process ID, month and sequence.
pub struct UniqIdGenerator;

impl UniqIdGenerator {
    /// Formats the next producer ID in a fixed-size inline buffer.
    pub fn next_id() -> MessageIdText {
        crate::common::message::message_client_id_setter::next_producer_id()
    }
}

/// An uppercase hexadecimal producer or physical message ID. IPv4 and IPv6 both fit inline.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct MessageIdText {
    bytes: [u8; Self::MAX_LEN],
    len: u8,
}

impl MessageIdText {
    /// Length of the IPv6 representation in bytes.
    pub const MAX_LEN: usize = (16 + 4 + 8) * 2;

    pub fn as_str(&self) -> &str {
        // Both constructors write only ASCII hexadecimal digits.
        std::str::from_utf8(&self.bytes[..usize::from(self.len)]).expect("message ID contains only ASCII hex")
    }

    /// Generates the Java producer ID suffix after copying this process's preformatted prefix.
    pub(crate) fn producer(prefix: &str, elapsed: i32, counter: u16) -> Self {
        // The fixed IP, PID and class-loader prefix is 20 (IPv4) or 44 (IPv6) hex digits.
        let len = prefix.len() + 12;
        let mut id = Self {
            bytes: [0; Self::MAX_LEN],
            len: len as u8,
        };
        let (head, tail) = id.bytes[..len].split_at_mut(prefix.len());
        head.copy_from_slice(prefix.as_bytes());
        for (pair, byte) in tail
            .chunks_exact_mut(2)
            .zip(elapsed.to_be_bytes().into_iter().chain(counter.to_be_bytes()))
        {
            pair.copy_from_slice(&upper_hex_pair(byte));
        }
        id
    }

    /// Encodes a persisted host verbatim, including all four bytes of its wire port.
    pub(crate) fn from_wire_host(host: &[u8], offset: i64) -> Option<Self> {
        let (ip, port) = host.split_last_chunk::<4>()?;
        match ip.len() {
            4 | 16 => Some(Self::from_parts(ip, port, offset)),
            _ => None,
        }
    }

    #[inline]
    fn from_parts(ip: &[u8], port: &[u8; 4], offset: i64) -> Self {
        let len = (ip.len() + 4 + 8) * 2;
        let mut id = Self {
            bytes: [0; Self::MAX_LEN],
            len: len as u8,
        };
        let octets = ip.iter().chain(port).copied().chain(offset.to_be_bytes());
        for (pair, byte) in id.bytes[..len].chunks_exact_mut(2).zip(octets) {
            pair.copy_from_slice(&upper_hex_pair(byte));
        }
        id
    }
}

impl fmt::Display for MessageIdText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for MessageIdText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_str().fmt(f)
    }
}

/// Formats the store IP octets, four-byte port and eight-byte signed offset in network byte order.
#[inline]
pub fn format_offset_msg_id(store_host: HostAddr, offset: i64) -> MessageIdText {
    match store_host {
        HostAddr::V4(ip, port) => MessageIdText::from_parts(&ip, &u32::from(port).to_be_bytes(), offset),
        HostAddr::V6(ip, port) => MessageIdText::from_parts(&ip, &u32::from(port).to_be_bytes(), offset),
    }
}

/// The client-visible ID borrows the producer's `UNIQ_KEY` when present.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientMsgId<'a> {
    Uniq(&'a str),
    Offset(MessageIdText),
}

impl ClientMsgId<'_> {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Uniq(text) => text,
            Self::Offset(id) => id.as_str(),
        }
    }
}

impl fmt::Display for ClientMsgId<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_ids_use_network_order_and_preserve_the_signed_offset_bits() {
        assert_eq!(
            format_offset_msg_id(HostAddr::V4([127, 0, 0, 1], 10911), -2).as_str(),
            "7F00000100002A9FFFFFFFFFFFFFFFFE"
        );
        let address = HostAddr::V6(std::net::Ipv6Addr::LOCALHOST.octets(), u16::MAX);
        assert_eq!(
            format_offset_msg_id(address, i64::MIN).as_str(),
            "000000000000000000000000000000010000FFFF8000000000000000"
        );
    }
}
