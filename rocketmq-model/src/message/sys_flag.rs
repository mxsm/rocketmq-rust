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

use super::HostAddr;
pub use crate::common::compression::compression_type::CompressionType;
use crate::common::sys_flag::message_sys_flag::MessageSysFlag;

/// The two transaction bits in the RocketMQ message system flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionType {
    Normal,
    Prepared,
    Commit,
    Rollback,
}

/// RocketMQ's wire system flag. Unknown bits are preserved when updating host flags.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SysFlag(i32);

impl SysFlag {
    pub const fn from_bits(bits: i32) -> Self {
        Self(bits)
    }

    pub const fn bits(self) -> i32 {
        self.0
    }

    /// Replaces both IPv6 bits with the address families that will be written.
    pub const fn with_hosts(self, born: HostAddr, store: HostAddr) -> Self {
        let mut flags = self.0 & !(MessageSysFlag::BORNHOST_V6_FLAG | MessageSysFlag::STOREHOSTADDRESS_V6_FLAG);
        if born.is_ipv6() {
            flags |= MessageSysFlag::BORNHOST_V6_FLAG;
        }
        if store.is_ipv6() {
            flags |= MessageSysFlag::STOREHOSTADDRESS_V6_FLAG;
        }
        Self(flags)
    }

    /// Returns the codec when the body is compressed.
    ///
    /// # Errors
    ///
    /// Returns a decoding error for an unrecognized codec on a compressed body.
    pub fn compression(self) -> rocketmq_error::Result<Option<CompressionType>> {
        if self.0 & MessageSysFlag::COMPRESSED_FLAG == 0 {
            return Ok(None);
        }
        MessageSysFlag::get_compression_type(self.0).map(Some)
    }

    pub const fn transaction(self) -> TransactionType {
        match MessageSysFlag::get_transaction_value(self.0) {
            MessageSysFlag::TRANSACTION_PREPARED_TYPE => TransactionType::Prepared,
            MessageSysFlag::TRANSACTION_COMMIT_TYPE => TransactionType::Commit,
            MessageSysFlag::TRANSACTION_ROLLBACK_TYPE => TransactionType::Rollback,
            _ => TransactionType::Normal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compression_requires_a_compressed_body_and_a_known_codec() {
        let unknown_codec = 0x700;
        assert_eq!(SysFlag::from_bits(unknown_codec).compression().unwrap(), None);
        assert!(SysFlag::from_bits(MessageSysFlag::COMPRESSED_FLAG | unknown_codec)
            .compression()
            .is_err());
        assert_eq!(
            SysFlag::from_bits(MessageSysFlag::COMPRESSED_FLAG)
                .compression()
                .unwrap(),
            Some(CompressionType::Zlib)
        );
        let bits = MessageSysFlag::TRANSACTION_COMMIT_TYPE
            | MessageSysFlag::COMPRESSED_FLAG
            | MessageSysFlag::COMPRESSION_LZ4_TYPE;
        let flags = SysFlag::from_bits(bits);
        assert_eq!(flags.compression().unwrap(), Some(CompressionType::LZ4));
        assert_eq!(flags.transaction(), TransactionType::Commit);
    }
}
