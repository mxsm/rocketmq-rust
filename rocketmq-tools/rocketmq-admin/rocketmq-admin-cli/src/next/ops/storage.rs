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

//! Synchronous primitives for the caller's storage I/O lane. Keep the log
//! private, publish each file once, and never propagate paths or OS messages.

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::path::Path;

use super::Error;
use crate::commands::snapshot::file::PrivateDir;

#[cfg(all(test, any(unix, windows)))]
mod tests;

const LIMIT: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Plan,
    Result,
}

fn valid_id(id: &str) -> bool {
    id.len() == 8 && id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

impl Kind {
    fn name(self, id: &str) -> Result<OsString, Error> {
        if !valid_id(id) {
            return Err(Error::Corrupt);
        }
        let kind = match self {
            Self::Plan => "plan",
            Self::Result => "result",
        };
        Ok(format!("{id}.{kind}.json").into())
    }
}

fn optional<T>(result: io::Result<T>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(Error::Storage),
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Access {
    Inspect,
    Record,
    Clean,
}

/// Pin the same private directory for the complete operation. The shared
/// filesystem lease lets other operations proceed and excludes cleanup from
/// intent through receipt. Process exit releases it even on a forced stop.
pub(super) struct Storage {
    directory: Option<PrivateDir>,
    lease: Option<File>,
    access: Access,
}

impl Storage {
    pub(super) fn open(contexts_file: &Path, access: Access) -> Result<Self, Error> {
        let path = contexts_file
            .parent()
            .filter(|_| contexts_file.is_absolute() && contexts_file.file_name().is_some())
            .ok_or(Error::Storage)?
            .join("ops");
        let directory = match access {
            Access::Record => Some(PrivateDir::create_durable(&path).map_err(|_| Error::Storage)?),
            Access::Inspect | Access::Clean => optional(PrivateDir::open(&path))?,
        };
        let lease = if let Some(dir) = &directory {
            match access {
                Access::Record => Some(dir.share_log(true).map_err(|_| Error::Storage)?),
                Access::Clean => Some(dir.lock_writer().map_err(|_| Error::Storage)?),
                // Fresh and copied logs may have no lock file.
                Access::Inspect => optional(dir.share_log(false))?,
            }
        } else {
            None
        };
        Ok(Self {
            directory,
            lease,
            access,
        })
    }

    pub(super) fn ids(&self) -> Result<Vec<String>, Error> {
        let Some(dir) = &self.directory else {
            return Ok(Vec::new());
        };
        let mut ids = Vec::new();
        for name in dir.names().map_err(|_| Error::Storage)? {
            if let Some(id) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".plan.json"))
                .filter(|id| valid_id(id))
            {
                ids.push(id.to_owned());
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    pub(super) fn read(&self, id: &str, kind: Kind) -> Result<Option<Vec<u8>>, Error> {
        let name = kind.name(id)?;
        let Some(dir) = &self.directory else {
            return Ok(None);
        };
        let Some(file) = optional(dir.open_file(&name))? else {
            return Ok(None);
        };
        crate::private_file::read_limited(file, LIMIT)
            .map(|text| Some(text.into_bytes()))
            .map_err(|e| match e.kind() {
                io::ErrorKind::InvalidData => Error::Corrupt,
                _ => Error::Storage,
            })
    }

    // If an imported log initially had no sidecar, a concurrent cleaner
    // may have created one and removed the receipt we just looked for.
    pub(super) fn check_snapshot(&self) -> Result<(), Error> {
        if self.lease.is_none()
            && let Some(dir) = &self.directory
            && optional(dir.share_log(false))?.is_some()
        {
            return Err(Error::Storage);
        }
        Ok(())
    }

    pub(super) fn publish(&self, id: &str, kind: Kind, bytes: &[u8]) -> Result<(), Error> {
        let name = kind.name(id)?;
        if bytes.is_empty() || bytes.len() > LIMIT || std::str::from_utf8(bytes).is_err() {
            return Err(Error::Corrupt);
        }
        if self.access != Access::Record {
            return Err(Error::Storage);
        }
        let dir = self.directory.as_ref().ok_or(Error::Storage)?;
        // An orphan result must never become evidence for a new operation.
        match kind {
            Kind::Plan if optional(dir.open_file(&Kind::Result.name(id)?))?.is_some() => return Err(Error::Conflict),
            Kind::Result if optional(dir.open_file(&Kind::Plan.name(id)?))?.is_none() => return Err(Error::Corrupt),
            Kind::Plan | Kind::Result => {}
        }
        dir.publish_durable(&name, bytes).map_err(|e| match e.kind() {
            io::ErrorKind::AlreadyExists => Error::Conflict,
            _ => Error::Storage,
        })
    }

    pub(super) fn remove(&self, id: &str, kind: Kind) -> Result<(), Error> {
        let name = kind.name(id)?;
        if self.access != Access::Clean {
            return Err(Error::Storage);
        }
        if let Some(dir) = &self.directory {
            if matches!(kind, Kind::Plan) && optional(dir.open_file(&Kind::Result.name(id)?))?.is_some() {
                return Err(Error::Conflict);
            }
            optional(dir.remove_durable(&name))?;
        }
        Ok(())
    }
}
