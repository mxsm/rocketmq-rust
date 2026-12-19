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

//! A private directory pins its parent chain during traversal. All recording
//! operations take a single child name and stay relative to the pinned directory.

use super::{File, OsStr, OsString, Path, invalid, io, platform};

const LOCK: &str = ".record.lock";

pub(super) enum OpenMode {
    Existing,
    Create,
    CreateDurable,
}

pub(crate) struct PrivateDir(platform::Directory);

impl PrivateDir {
    /// Only the final component may be created. Never change existing permissions.
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        match Self::open(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Self::locate(path, OpenMode::Create),
            result => result,
        }
    }

    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Self::locate(path, OpenMode::Existing)
    }

    /// Include the new directory entry in the durability boundary on Unix.
    pub(crate) fn create_durable(path: &Path) -> io::Result<Self> {
        Self::locate(path, OpenMode::CreateDurable)
    }

    fn locate(path: &Path, mode: OpenMode) -> io::Result<Self> {
        let name = path.file_name().ok_or_else(invalid)?;
        let parent = platform::Directory::open(path)?;
        parent.private_child(name, mode).map(Self)
    }

    /// Keep the returned handle for the writer's entire lifetime. Never unlink
    /// a lock path on release, as another writer may already be using its inode.
    pub(crate) fn lock_writer(&self) -> io::Result<File> {
        let file = self.lock_file()?;
        file.try_lock()?;
        Ok(file)
    }

    fn lock_file(&self) -> io::Result<File> {
        let name = OsStr::new(LOCK);
        match self.0.create_private(name) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => self.0.open_private(name),
            result => result,
        }
    }

    /// Multiple operation writers publish disjoint immutable files. Only
    /// pruning needs an exclusive lock. Readers never create a sidecar.
    pub(crate) fn share_log(&self, create: bool) -> io::Result<File> {
        let file = if create {
            self.lock_file()?
        } else {
            self.0.open_private(OsStr::new(LOCK))?
        };
        file.try_lock_shared()?;
        Ok(file)
    }

    pub(crate) fn names(&self) -> io::Result<Vec<OsString>> {
        self.names_up_to(usize::MAX)
    }

    /// Bound enumeration itself, counting the lock file before filtering it out.
    pub(crate) fn names_up_to(&self, limit: usize) -> io::Result<Vec<OsString>> {
        let mut entries = self.0.names(limit)?;
        entries.retain(|name| !is_lock(name));
        Ok(entries)
    }

    pub(crate) fn create_file(&self, name: &OsStr) -> io::Result<File> {
        self.0.create_private(child(name)?)
    }

    /// Publish complete bytes exactly once in this pinned directory. The
    /// caller may act on an intent only after the publication itself is durable.
    pub(crate) fn publish_durable(&self, name: &OsStr, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write;

        let name = child(name)?;
        let stage = OsString::from(format!(".rmq-{}.tmp", uuid::Uuid::new_v4().simple()));
        let mut file = self.create_file(&stage)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        // Windows needs the writer closed before moving or deleting a file.
        drop(file);
        let result = written.and_then(|()| self.0.publish_durable(&stage, name));
        if result.is_err() {
            self.0.cleanup(&stage);
        }
        result
    }

    pub(crate) fn open_file(&self, name: &OsStr) -> io::Result<File> {
        self.0.open_private(child(name)?)
    }

    pub(crate) fn remove_file(&self, name: &OsStr) -> io::Result<()> {
        // Validate links, type and ownership even when pruning. Windows needs
        // the read handle closed before unlinking the entry.
        drop(self.open_file(name)?);
        self.0.remove(name)
    }

    pub(crate) fn remove_durable(&self, name: &OsStr) -> io::Result<()> {
        self.remove_file(name)?;
        #[cfg(unix)]
        self.0.sync()?;
        Ok(())
    }
}

fn is_lock(name: &OsStr) -> bool {
    name.eq_ignore_ascii_case(OsStr::new(LOCK))
}

fn child(name: &OsStr) -> io::Result<&OsStr> {
    if Path::new(name).file_name() != Some(name) || is_lock(name) || name.as_encoded_bytes().contains(&0) {
        return Err(invalid());
    }
    #[cfg(windows)]
    if !platform::normal(name) {
        return Err(invalid());
    }
    Ok(name)
}
