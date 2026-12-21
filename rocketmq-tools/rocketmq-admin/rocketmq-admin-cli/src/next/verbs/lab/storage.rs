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

//! A lab is discoverable only while both its owner and worker hold leases.
//! Never edit the user's context file. Only collect our marked, inactive slots.

use std::ffi::OsStr;
use std::fs::{self, File, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rocketmq_admin_core::named_context::NamedContext;
use uuid::Uuid;

use crate::commands::snapshot::file::PrivateDir;
use crate::next::ops;
use crate::next::reads::Error;

const MARK: &[u8] = b"rocketmq-lab-v1";
const FILE: &str = "contexts.toml";
const ACTIVE: &str = ".interactive";
const OWNER: &str = ".lease";
const WORKER: &str = ".worker";
const BUSY: &str = "More than one context named lab. Supply the printed --context-file.";

fn pool() -> Result<PathBuf, Error> {
    let profile = ops::context_path(None)?;
    let parent = profile.parent().ok_or(Error::Usage("No lab profile directory."))?;
    let path = parent.join("labs");
    if path.to_str().is_none_or(|s| s.contains([',', '\r', '\n'])) {
        return Err(Error::Usage(
            "A lab requires a UTF-8 profile path without commas or line breaks.",
        ));
    }
    Ok(path)
}

fn slots(dir: &PrivateDir) -> io::Result<impl Iterator<Item = String>> {
    Ok(dir.names_up_to(1024)?.into_iter().filter_map(|s| {
        let s = s.into_string().ok()?;
        let id = s.strip_prefix("lab-")?;
        (id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())).then_some(s)
    }))
}

fn marked(dir: &PrivateDir, name: &str) -> bool {
    dir.open_file(OsStr::new(name))
        .and_then(|file| crate::private_file::read_limited(file, MARK.len()))
        .is_ok_and(|s| s.as_bytes() == MARK)
}

fn held(dir: &PrivateDir, name: &str) -> bool {
    dir.open_file(OsStr::new(name))
        .is_ok_and(|file| matches!(file.try_lock(), Err(TryLockError::WouldBlock)))
}

fn discover(root: &Path) -> io::Result<Vec<PathBuf>> {
    let pool = match PrivateDir::open(root) {
        Ok(dir) => dir,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut files = Vec::new();
    for slot in slots(&pool)? {
        let path = root.join(slot);
        if let Ok(dir) = PrivateDir::open(&path)
            && marked(&dir, ACTIVE)
            && held(&dir, OWNER)
            && held(&dir, WORKER)
        {
            files.push(path.join(FILE));
        }
    }
    Ok(files)
}

// Only resolve the implicit alias. Explicit files always retain their normal meaning.
pub(super) fn active() -> Result<Option<PathBuf>, &'static str> {
    let Ok(root) = pool() else { return Ok(None) };
    let files = discover(&root).map_err(|_| "Cannot inspect the private lab directory.")?;
    match files.as_slice() {
        [] => Ok(None),
        [file] if NamedContext::load("lab", None).is_err() => Ok(Some(file.clone())),
        _ => Err(BUSY),
    }
}

fn collect(root: &Path, pool: &PrivateDir) -> io::Result<()> {
    'slot: for slot in slots(pool)? {
        let path = root.join(slot);
        let Ok(dir) = PrivateDir::open(&path) else { continue };
        let Ok(owner) = dir.open_file(OsStr::new(OWNER)) else {
            continue;
        };
        if owner.try_lock().is_err()
            || !owner
                .try_clone()
                .and_then(|handle| crate::private_file::read_limited(handle, MARK.len()))
                .is_ok_and(|s| s.as_bytes() == MARK)
        {
            continue;
        }
        // A killed parent closes its pipe before the worker observes EOF.
        let worker = match dir.open_file(OsStr::new(WORKER)) {
            Ok(file) => {
                let end = Instant::now() + Duration::from_secs(1);
                loop {
                    match file.try_lock() {
                        Ok(()) => break Some(file),
                        Err(TryLockError::WouldBlock) if Instant::now() < end => {
                            std::thread::sleep(Duration::from_millis(10))
                        }
                        Err(_) => continue 'slot,
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(_) => continue,
        };
        drop((worker, owner, dir));
        fs::remove_dir_all(path)?;
    }
    Ok(())
}

struct Open {
    lease: File,
    dir: PrivateDir,
}

/// Windows cannot remove a directory while one of its handles is open, so
/// the handles have to go before the directory does.
pub(super) struct Slot {
    pub(super) root: PathBuf,
    open: Option<Open>,
}

impl Slot {
    pub(super) fn allocate() -> Result<Self, Error> {
        let root = pool()?;
        Self::create(&root).map_err(|_| Error::Unavailable("Cannot create or collect the private lab directory."))
    }

    fn create(pool_path: &Path) -> io::Result<Self> {
        if let Some(parent) = pool_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let pool = PrivateDir::create(pool_path)?;
        let deadline = Instant::now() + Duration::from_secs(3);
        let _guard = loop {
            match pool.lock_writer() {
                Ok(file) => break file,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e),
            }
        };
        collect(pool_path, &pool)?;
        let root = pool_path.join(format!("lab-{}", Uuid::new_v4().simple()));
        let dir = PrivateDir::create(&root)?;
        let mut lease = dir.create_file(OsStr::new(OWNER))?;
        lease.try_lock()?;
        lease.write_all(MARK)?;
        Ok(Self {
            root,
            open: Some(Open { lease, dir }),
        })
    }

    fn dir(&self) -> io::Result<&PrivateDir> {
        self.open
            .as_ref()
            .map(|open| &open.dir)
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    // Transfer ownership from the lease to the pool lock after reaping the
    // child. If this fails, collect() retries under the next pool lock.
    pub(super) fn discard(&mut self) -> io::Result<()> {
        let (Some(parent), Some(open)) = (self.root.parent(), &self.open) else {
            return Ok(());
        };
        let pool = PrivateDir::open(parent)?;
        let _guard = pool.lock_writer()?;
        if held(&open.dir, WORKER) {
            return Ok(());
        }
        // On Windows a second handle cannot read the locked marker.
        open.lease.unlock()?;
        if marked(&open.dir, OWNER) {
            self.open = None;
            fs::remove_dir_all(&self.root)?;
        }
        Ok(())
    }

    pub(super) fn publish(&self, bytes: &[u8]) -> io::Result<PathBuf> {
        self.dir()?.publish_durable(OsStr::new(FILE), bytes)?;
        Ok(self.root.join(FILE))
    }

    pub(super) fn announce(&self) -> io::Result<()> {
        self.dir()?.publish_durable(OsStr::new(ACTIVE), MARK)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_start_only_collects_marked_inactive_slots() {
        let mut root = std::env::temp_dir();
        // macOS links its temp directory. Windows would add a verbatim prefix,
        // which a private directory path must not have.
        if cfg!(unix) {
            root = root.canonicalize().unwrap();
        }
        root.push(Uuid::new_v4().simple().to_string());
        let mut first = Slot::create(&root).unwrap();
        let unrelated = root.join(format!("lab-{}", Uuid::new_v4().simple()));
        fs::create_dir(&unrelated).unwrap();
        fs::write(unrelated.join(OWNER), b"unrelated").unwrap();
        let worker = first.dir().unwrap().create_file(OsStr::new(WORKER)).unwrap();
        worker.try_lock().unwrap();
        first.announce().unwrap();
        let second = Slot::create(&root).unwrap();
        assert_eq!(discover(&root).unwrap(), vec![first.root.join(FILE)]);
        let stale = second.root.clone();
        drop(second);
        let third = Slot::create(&root).unwrap();
        assert!(!stale.exists());
        assert!(unrelated.exists() && first.root.exists());
        first.discard().unwrap();
        assert!(first.root.exists());
        drop(worker);
        first.discard().unwrap();
        assert!(!first.root.exists() && third.root.exists());
        drop((third, first));
        fs::remove_dir_all(root).unwrap();
    }
}
