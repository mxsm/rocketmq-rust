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

use std::net::SocketAddr;

use bytes::BufMut;

/// IP address and port as persisted in a CommitLog frame.
///
/// IPv6 scope IDs and flow information have no representation in the frame.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum HostAddr {
    V4([u8; 4], u16),
    V6([u8; 16], u16),
}

impl Default for HostAddr {
    fn default() -> Self {
        Self::V4([0; 4], 0)
    }
}

impl HostAddr {
    pub const fn is_ipv6(self) -> bool {
        matches!(self, Self::V6(..))
    }

    /// Writes the network-order IP octets followed by a four-byte big-endian port.
    ///
    /// # Panics
    ///
    /// Panics if the buffer cannot accept the complete address (8 or 20 bytes).
    pub fn encode_into(self, buffer: &mut impl BufMut) {
        let port = match self {
            Self::V4(ip, port) => {
                buffer.put_slice(&ip);
                port
            }
            Self::V6(ip, port) => {
                buffer.put_slice(&ip);
                port
            }
        };
        buffer.put_u32(u32::from(port));
    }
}

impl From<SocketAddr> for HostAddr {
    fn from(address: SocketAddr) -> Self {
        match address {
            SocketAddr::V4(v4) => Self::V4(v4.ip().octets(), v4.port()),
            SocketAddr::V6(v6) => Self::V6(v6.ip().octets(), v6.port()),
        }
    }
}

impl From<HostAddr> for SocketAddr {
    fn from(address: HostAddr) -> Self {
        match address {
            HostAddr::V4(ip, port) => (ip, port).into(),
            HostAddr::V6(ip, port) => (ip, port).into(),
        }
    }
}
