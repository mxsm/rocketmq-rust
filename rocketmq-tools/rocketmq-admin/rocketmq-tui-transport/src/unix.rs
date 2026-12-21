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

use std::fs::{self, DirBuilder, File, Metadata, Permissions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixListener as StdListener;
use std::path::{Path, PathBuf};

use rocketmq_tui_protocol::SessionId;
use rustix::fs::{open, Mode, OFlags};
use rustix::process::{geteuid, getuid};
use tokio::net::{UnixListener, UnixStream};

pub(crate) type ServerStream = UnixStream;
pub(crate) type ClientStream = UnixStream;

fn require_user(uid: u32) -> io::Result<()> {
    let user = geteuid();
    if getuid() != user || uid != user.as_raw() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn private_directory(path: &Path) -> io::Result<()> {
    check_directory(&fs::symlink_metadata(path)?)
}

fn check_directory(dir: &Metadata) -> io::Result<()> {
    if !dir.is_dir() || dir.mode() & 0o7777 != 0o700 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    require_user(dir.uid())
}

pub(crate) fn directory(create: bool) -> io::Result<PathBuf> {
    // The adapter and TUI can have different environments. Use a short,
    // fixed parent so even a full session ID fits in sockaddr_un on macOS.
    #[cfg(target_os = "macos")]
    let parent = Path::new("/private/tmp");
    #[cfg(not(target_os = "macos"))]
    let parent = Path::new("/tmp");
    let metadata = fs::symlink_metadata(parent)?;
    // A shared parent must be sticky so another user cannot swap our directory.
    if !metadata.is_dir() || metadata.uid() != 0 || (metadata.mode() & 0o022 != 0 && metadata.mode() & 0o1000 == 0) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let uid = geteuid().as_raw();
    require_user(uid)?;
    let dir = parent.join(format!("rocketmq-tui-{uid}"));
    if create {
        match DirBuilder::new().mode(0o700).create(&dir) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
    }
    private_directory(&dir)?;
    Ok(dir)
}

// Replacements at the same name must survive both exit and later discovery.
struct OwnedPath {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl OwnedPath {
    fn new(path: PathBuf, metadata: &Metadata) -> Self {
        Self {
            path,
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
}

impl Drop for OwnedPath {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|meta| meta.dev() == self.dev && meta.ino() == self.ino) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) struct Record {
    _name: OwnedPath,
    _lease: Option<OwnedPath>,
    pub(super) file: File,
}

fn create_private(path: &Path) -> io::Result<(OwnedPath, File)> {
    let file = File::options().create_new(true).write(true).mode(0o600).open(path)?;
    let name = OwnedPath::new(path.to_owned(), &file.metadata()?);
    file.set_permissions(Permissions::from_mode(0o600))?;
    Ok((name, file))
}

#[cfg(test)]
pub(crate) fn publish(path: &Path, bytes: &[u8]) -> io::Result<Record> {
    publish_record(path, bytes, None)
}

fn publish_record(path: &Path, bytes: &[u8], socket: Option<&OwnedPath>) -> io::Result<Record> {
    private_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
    let (stage, mut file) = create_private(&path.with_extension("pending"))?;
    // Take the lock before publication. The kernel releases it even on SIGKILL.
    file.try_lock()?;
    file.write_all(bytes)?;
    // A discoverable record must already have its complete lease.
    let lease = if let Some(socket) = socket {
        let (name, lease) = create_private(&path.with_extension("lease"))?;
        let identity = [stage.dev, stage.ino, socket.dev, socket.ino];
        serde_json::to_writer(lease, &identity).map_err(io::Error::other)?;
        Some(name)
    } else {
        None
    };
    let meta = file.metadata()?;
    // Publish complete bytes without overwriting a pre-existing record or link.
    fs::hard_link(&stage.path, path)?;
    Ok(Record {
        _name: OwnedPath::new(path.to_owned(), &meta),
        _lease: lease,
        file,
    })
}

pub(crate) fn open_record(path: &Path) -> io::Result<File> {
    private_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let meta = file.metadata()?;
    if !meta.is_file() || meta.mode() & 0o7777 != 0o600 || meta.nlink() != 1 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    require_user(meta.uid())?;
    Ok(file)
}

fn socket_path(dir: &Path, id: &SessionId) -> PathBuf {
    dir.join(format!("{}.sock", id.as_str()))
}

fn check_socket(meta: &Metadata) -> io::Result<()> {
    if !meta.file_type().is_socket() || meta.nlink() != 1 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    require_user(meta.uid())
}

pub(crate) struct Listener {
    _name: OwnedPath,
    socket: UnixListener,
}

// The discovery JSON must stay readable by older adapters. Keep the two
// device/inode pairs in a separate private file, never a PID or a path.
// Records from versions without leases are left alone, even if unlocked.
pub(super) fn check_publisher(path: &Path, file: &File) -> io::Result<()> {
    match file.try_lock_shared() {
        Err(std::fs::TryLockError::WouldBlock) => return Ok(()),
        Err(std::fs::TryLockError::Error(error)) => return Err(error),
        Ok(()) => {}
    }
    let lease_path = path.with_extension("lease");
    let meta = file.metadata()?;
    let lease = match open_record(&lease_path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // An older publisher, or a concurrent reader already retired it.
            let current = fs::symlink_metadata(path)?;
            return if (current.dev(), current.ino()) == (meta.dev(), meta.ino()) {
                Ok(())
            } else {
                Err(io::ErrorKind::NotFound.into())
            };
        }
        result => result?,
    };
    let mut bytes = Vec::new();
    (&lease).take(128).read_to_end(&mut bytes)?;
    let [dev, ino, socket_dev, socket_ino]: [u64; 4] =
        serde_json::from_slice(&bytes).map_err(|_| io::ErrorKind::InvalidData)?;
    if (dev, ino) != (meta.dev(), meta.ino()) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // Reuse the same identity checks as a normal shutdown. Even if the
    // socket has been replaced, it no longer belongs to this record.
    let _lease = OwnedPath::new(lease_path, &lease.metadata()?);
    let socket = path.with_extension("sock");
    if let Ok(current) = fs::symlink_metadata(&socket) {
        if check_socket(&current).is_ok()
            && current.mode() & 0o7777 == 0o600
            && (current.dev(), current.ino()) == (socket_dev, socket_ino)
        {
            drop(OwnedPath::new(socket, &current));
        }
    }
    let _record = OwnedPath::new(path.to_owned(), &meta);
    Err(io::ErrorKind::NotFound.into())
}

impl Listener {
    pub(super) fn publish(&self, path: &Path, bytes: &[u8]) -> io::Result<Record> {
        publish_record(path, bytes, Some(&self._name))
    }

    pub(crate) fn bind(dir: &Path, id: &SessionId) -> io::Result<Self> {
        private_directory(dir)?;
        let path = socket_path(dir, id);
        // Do not unlink an existing endpoint or change the process-wide umask.
        // Only this user can traverse the directory while we restrict the socket.
        let socket = StdListener::bind(&path)?;
        let meta = fs::symlink_metadata(&path)?;
        check_socket(&meta)?;
        let name = OwnedPath::new(path, &meta);
        fs::set_permissions(&name.path, Permissions::from_mode(0o600))?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            _name: name,
            socket: UnixListener::from_std(socket)?,
        })
    }

    pub(crate) async fn accept(&self) -> io::Result<ServerStream> {
        let (stream, _) = self.socket.accept().await?;
        require_user(stream.peer_cred()?.uid())?;
        Ok(stream)
    }
}

/// Check the private directory and the socket of a published endpoint.
///
/// These are blocking filesystem reads. `Target::select` runs them where
/// blocking I/O is allowed, never on an async worker.
pub(crate) fn check_endpoint(dir: &Path, id: &SessionId) -> io::Result<()> {
    check_directory(&fs::symlink_metadata(dir)?)?;
    let meta = fs::symlink_metadata(socket_path(dir, id))?;
    check_socket(&meta)?;
    if meta.mode() & 0o7777 != 0o600 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(crate) async fn connect(dir: &Path, id: &SessionId) -> io::Result<ClientStream> {
    // `Target::select` already checked the directory and the socket. Only this
    // user can change entries in the private directory, and the peer's user
    // is checked again below.
    let stream = UnixStream::connect(socket_path(dir, id)).await?;
    require_user(stream.peer_cred()?.uid())?;
    Ok(stream)
}

#[cfg(test)]
mod tests;
