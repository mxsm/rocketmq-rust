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

//! Same-user local transport for Admin TUI sessions and their adapter.
//!
//! Discovery and binding are synchronous startup operations. Run them at the
//! process boundary or on a managed blocking lane. Neither discovery nor a
//! successful handshake grants permission to execute an Admin command.

mod discovery;
mod wire;

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
use unix as platform;
#[cfg(windows)]
use windows as platform;

use std::io;

pub use discovery::{discover, valid_alias, Target};
use rocketmq_tui_protocol::{SessionId, SessionInfo, PROTOCOL_VERSION};
pub use wire::{in_memory, Client, Incoming, Server};

/// An advertised window. Dropping the listener retires its own publication
/// and endpoint. The owner must also stop any accepted connections.
pub struct Listener {
    // Unpublish before releasing the last listening handle.
    _record: platform::Record,
    endpoint: platform::Listener,
    info: SessionInfo,
}

impl Listener {
    /// Create a new local instance inside a Tokio runtime with I/O enabled.
    ///
    /// # Errors
    /// Returns an error for invalid aliases, unavailable OS randomness, unsafe
    /// directory permissions, or failure to bind or publish the instance.
    ///
    /// # Panics
    /// Requires the Tokio I/O driver, just like the underlying IPC listener.
    pub fn bind(alias: &str) -> io::Result<Self> {
        if !valid_alias(alias) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|_| io::Error::other("session randomness unavailable"))?;
        let info = SessionInfo {
            alias: alias.to_owned(),
            session_id: SessionId::from_bytes(bytes),
            protocol_version: PROTOCOL_VERSION,
            // No pairing authority is attached to a transport-only window.
            pairable: false,
        };
        let dir = platform::directory(true)?;
        let endpoint = platform::Listener::bind(&dir, &info.session_id)?;
        let record = discovery::publish(&dir, &info)?;
        Ok(Self {
            _record: record,
            endpoint,
            info,
        })
    }

    /// The public record contains no endpoint address or context.
    pub fn info(&self) -> &SessionInfo {
        &self.info
    }

    /// Accept a local peer. Run the bounded handshake separately so a stalled
    /// peer cannot prevent a second connection from being accepted.
    ///
    /// # Errors
    /// Returns a platform error if accepting or checking peer identity fails.
    pub async fn accept(&self) -> io::Result<Incoming> {
        let stream = self.endpoint.accept().await?;
        Ok(Incoming::new(stream, self.info.session_id.clone()))
    }
}

#[cfg(test)]
mod tests;
