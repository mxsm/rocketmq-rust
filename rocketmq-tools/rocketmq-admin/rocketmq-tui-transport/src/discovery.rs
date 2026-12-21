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

use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};

use rocketmq_tui_protocol::{frame, ErrorCode, SessionId, SessionInfo, PROTOCOL_VERSION};

use crate::{platform, Client};

// The wire frame limit is much larger than a record containing only an alias,
// a fixed-size ID, a version and a pairing flag.
const MAX_RECORD_BYTES: u64 = 1024;

/// Window aliases are display labels, never path components. Require 1–64
/// ASCII characters starting with a letter or digit.
pub fn valid_alias(alias: &str) -> bool {
    (1..=64).contains(&alias.len())
        && alias.as_bytes()[0].is_ascii_alphanumeric()
        && alias
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn record_path(dir: &Path, id: &SessionId) -> PathBuf {
    dir.join(format!("{}.json", id.as_str()))
}

fn encode_record(info: &SessionInfo) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(info).map_err(io::Error::other)?;
    // Only the boolean changes. Pad the shorter spelling with JSON whitespace
    // so that updates never need to truncate the file while readers use it.
    if info.pairable {
        bytes.push(b' ');
    }
    Ok(bytes)
}

pub(super) fn publish(dir: &Path, info: &SessionInfo, endpoint: &platform::Listener) -> io::Result<platform::Record> {
    endpoint.publish(&record_path(dir, &info.session_id), &encode_record(info)?)
}

pub(super) fn update(record: &mut platform::Record, info: &SessionInfo) -> io::Result<()> {
    let bytes = encode_record(info)?;
    // Reuse the original handle even if the name has since been replaced.
    record.file.rewind()?;
    record.file.write_all(&bytes)
}

fn read_record(dir: &Path, id: &SessionId) -> io::Result<SessionInfo> {
    let path = record_path(dir, id);
    let file = platform::open_record(&path)?;
    #[cfg(unix)]
    platform::check_publisher(&path, &file)?;
    let mut bytes = Vec::with_capacity(MAX_RECORD_BYTES as usize + 1);
    file.take(MAX_RECORD_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_RECORD_BYTES as usize {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let info: SessionInfo = frame::decode_payload(&bytes).map_err(io::Error::other)?;
    if info.session_id != *id || !valid_alias(&info.alias) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(info)
}

/// List valid records without connecting to a window. A record may disappear
/// between listing and selection. One unreadable record cannot hide the rest.
/// On Unix, discovery also retires abandoned publications whose record and
/// socket identities can be verified after an unclean shutdown.
///
/// # Errors
/// Fails if the private directory exists but cannot be safely enumerated.
pub fn discover() -> io::Result<Vec<SessionInfo>> {
    let dir = match platform::directory(false) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        result => result?,
    };
    let mut sessions = Vec::new();
    for entry in std::fs::read_dir(&dir)? {
        let name = entry?.file_name();
        let Some(stem) = name.to_str().and_then(|name| name.strip_suffix(".json")) else {
            continue;
        };
        if let Ok(id) = SessionId::try_from(stem.to_owned()) {
            if let Ok(info) = read_record(&dir, &id) {
                sessions.push(info);
            }
        }
    }
    sessions.sort_by(|a, b| (&a.alias, a.session_id.as_str()).cmp(&(&b.alias, b.session_id.as_str())));
    Ok(sessions)
}

/// A selected instance. The endpoint is always derived locally from its ID.
pub struct Target {
    dir: PathBuf,
    id: SessionId,
}

impl Target {
    /// Reopen the private record by ID, independently of a prior listing, and
    /// check its endpoint. This performs blocking filesystem reads.
    ///
    /// # Errors
    /// Rejects missing, invalid, inaccessible or incompatible records, and
    /// endpoints that are not private to this user.
    pub fn select(id: &SessionId) -> io::Result<Self> {
        let dir = platform::directory(false)?;
        if read_record(&dir, id)?.protocol_version != PROTOCOL_VERSION {
            return Err(io::Error::new(io::ErrorKind::InvalidData, ErrorCode::VersionMismatch));
        }
        platform::check_endpoint(&dir, id)?;
        Ok(Self { dir, id: id.clone() })
    }

    /// Connect and require a matching hello from the selected window.
    ///
    /// # Errors
    /// Rejects inaccessible, unresponsive, stale or incompatible peers.
    ///
    /// # Panics
    /// Requires a Tokio runtime with I/O and time enabled.
    pub async fn connect(&self) -> io::Result<Client> {
        tokio::time::timeout(crate::wire::HANDSHAKE_TIMEOUT, async {
            let stream = platform::connect(&self.dir, &self.id).await?;
            Client::handshake(stream, &self.id).await
        })
        .await?
    }
}
