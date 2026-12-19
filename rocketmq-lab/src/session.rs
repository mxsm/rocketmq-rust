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

//! Files shared with the parent. Nothing in this directory is ever reused.
use std::env;
use std::fs::{self, File, OpenOptions};
#[cfg(not(windows))]
use std::io::Read;
use std::io::Write;
use std::path::{Path, PathBuf};

#[cfg(windows)]
use rocketmq_admin_core::private_file::windows::{
    create_private_directory, create_private_stream as private_file, verify_private,
};
use zeroize::Zeroizing;

use crate::Error;
use crate::config::Ports;

const LEASE: &[u8] = b"rocketmq-lab-v1";

/// Hold an independent lock until the process exits. A collector must acquire
/// both locks before deleting the directory, even if the CLI has been killed.
pub(crate) struct Session {
    pub(crate) root: PathBuf,
    _lock: File,
}

impl Session {
    pub(crate) fn open() -> Result<Self, Error> {
        let root = env::current_dir()?;
        for key in ["HOME", "ROCKETMQ_HOME"] {
            let path = env::var_os(key).map(PathBuf::from).ok_or(Error::Session)?;
            if !path.is_absolute() || path.canonicalize()? != root.canonicalize()? {
                return Err(Error::Session);
            }
        }
        // Commas and custom path separators turn a single CommitLog into
        // multiple stores, potentially outside the private directory.
        if root.to_str().is_none_or(|s| s.contains([',', '\r', '\n']))
            || env::var_os("rocketmq.broker.multiPathSplitter").is_some()
        {
            return Err(Error::Session);
        }
        Self::claim(root)
    }

    fn claim(root: PathBuf) -> Result<Self, Error> {
        let dir = root.symlink_metadata()?;
        let marker = root.join(".lease");
        if !dir.is_dir() || !marker.symlink_metadata()?.is_file() || root.read_dir()?.count() != 1 {
            return Err(Error::Session);
        }
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use rustix::fs::OFlags;
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
        }
        let lease = options.read(true).open(marker)?;
        #[cfg(windows)]
        let lease = verify_private(lease)?;
        let meta = lease.metadata()?;
        if !meta.is_file() || meta.len() != LEASE.len() as u64 {
            return Err(Error::Session);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let uid = rustix::process::geteuid().as_raw();
            if dir.uid() != uid || meta.uid() != uid || (dir.mode() | meta.mode()) & 0o077 != 0 || meta.nlink() != 1 {
                return Err(Error::Session);
            }
        }
        if !matches!(lease.try_lock(), Err(fs::TryLockError::WouldBlock)) {
            return Err(Error::Session);
        }
        // Windows file locks also prevent reads by another process.
        #[cfg(not(windows))]
        {
            let mut bytes = [0; LEASE.len()];
            (&lease).read_exact(&mut bytes)?;
            if bytes != LEASE {
                return Err(Error::Session);
            }
        }
        let lock = private_file(&root.join(".worker"))?;
        lock.try_lock().map_err(|_| Error::Session)?;
        Ok(Self { root, _lock: lock })
    }

    pub(crate) fn install_acl(&self) -> Result<(), Error> {
        let access = Zeroizing::new(env::var("ROCKETMQ_LAB_ACCESS_KEY").map_err(|_| Error::Credentials)?);
        let secret = Zeroizing::new(env::var("ROCKETMQ_LAB_SECRET_KEY").map_err(|_| Error::Credentials)?);
        if !access.strip_prefix("lab").is_some_and(|key| lower_hex(key, 32)) || !lower_hex(&secret, 64) {
            return Err(Error::Credentials);
        }
        create_private_directory(&self.root.join("auth"))?;
        let mut file = private_file(&self.root.join("plain_acl.yml"))?;
        writeln!(
            file,
            "accounts:\n  - accessKey: \"{}\"\n    secretKey: \"{}\"\n    admin: true",
            access.as_str(),
            secret.as_str()
        )?;
        Ok(())
    }
}

fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length && value.bytes().all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
}

#[cfg(not(windows))]
fn create_private_directory(path: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

#[cfg(not(windows))]
fn private_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.create_new(true).write(true).open(path)
}

pub(crate) fn publish(ports: Ports) -> Result<(), Error> {
    let mut file = private_file(Path::new(".ready.tmp"))?;
    serde_json::to_writer(&mut file, &ports).map_err(|_| Error::Session)?;
    file.flush()?;
    drop(file);
    fs::rename(".ready.tmp", "ready.json")?;
    Ok(())
}
