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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

pub use discovery::{discover, valid_alias, Target};
use rocketmq_tui_protocol::{SessionId, SessionInfo, PROTOCOL_VERSION};
pub use wire::{in_memory, Client, Incoming, Server};

/// Generate a fresh six-digit comparison label for a local pairing prompt.
/// A code is display-only. It is never proof of identity or authorization.
///
/// # Errors
/// Fails if OS randomness is unavailable.
pub fn pairing_code() -> io::Result<String> {
    let value = getrandom::u64().map_err(|_| io::Error::other("pairing randomness unavailable"))?;
    Ok(format!("{:06}", value % 1_000_000))
}

/// An advertised window. Dropping the listener retires its own publication
/// and endpoint. The owner must also stop any accepted connections.
pub struct Listener {
    // Unpublish before releasing the last listening handle.
    record: Mutex<platform::Record>,
    endpoint: platform::Listener,
    // Both snapshots stay valid for the life of the listener. Reading the
    // current one never waits for the filesystem or borrows a lock guard.
    unavailable: SessionInfo,
    available: SessionInfo,
    pairable: AtomicBool,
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
        let record = discovery::publish(&dir, &info, &endpoint)?;
        Ok(Self {
            record: Mutex::new(record),
            endpoint,
            available: SessionInfo {
                pairable: true,
                ..info.clone()
            },
            unavailable: info,
            pairable: AtomicBool::new(false),
        })
    }

    /// Snapshot of the last successful publication, without an endpoint or context.
    pub fn info(&self) -> &SessionInfo {
        self.snapshot(self.pairable.load(Ordering::Acquire))
    }

    fn snapshot(&self, pairable: bool) -> &SessionInfo {
        if pairable {
            &self.available
        } else {
            &self.unavailable
        }
    }

    /// Advertise whether this window accepts pairing requests. This hint
    /// grants no access. Call at startup or on a managed blocking lane.
    ///
    /// # Errors
    /// Returns an error if the owned record cannot be updated. The local
    /// snapshot advances only after a successful write.
    pub fn set_pairable(&self, pairable: bool) -> io::Result<()> {
        let mut record = self
            .record
            .lock()
            .map_err(|_| io::Error::other("discovery record unavailable"))?;
        discovery::update(&mut record, self.snapshot(pairable))?;
        self.pairable.store(pairable, Ordering::Release);
        Ok(())
    }

    /// Accept a local peer. Run the bounded handshake separately so a stalled
    /// peer cannot prevent a second connection from being accepted.
    ///
    /// # Errors
    /// Returns a platform error if accepting or checking peer identity fails.
    pub async fn accept(&self) -> io::Result<Incoming> {
        let stream = self.endpoint.accept().await?;
        Ok(Incoming::new(stream, self.info().session_id.clone()))
    }
}

#[cfg(test)]
mod tests;
