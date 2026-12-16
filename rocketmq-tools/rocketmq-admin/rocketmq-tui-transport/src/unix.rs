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
use std::io::{self, Write};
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

// Both the record and the listener keep their handles alive through unlink.
// A restart or replacement at the same name must survive this instance's exit.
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
    pub(super) file: File,
}

pub(crate) fn publish(path: &Path, bytes: &[u8]) -> io::Result<Record> {
    private_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
    let stage = path.with_extension("pending");
    let mut file = File::options().create_new(true).write(true).mode(0o600).open(&stage)?;
    let meta = file.metadata()?;
    let stage = OwnedPath::new(stage, &meta);
    file.set_permissions(Permissions::from_mode(0o600))?;
    file.write_all(bytes)?;
    // Publish complete bytes without overwriting a pre-existing record or link.
    fs::hard_link(&stage.path, path)?;
    Ok(Record {
        _name: OwnedPath::new(path.to_owned(), &meta),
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

impl Listener {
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

pub(crate) async fn connect(dir: &Path, id: &SessionId) -> io::Result<ClientStream> {
    check_directory(&tokio::fs::symlink_metadata(dir).await?)?;
    let path = socket_path(dir, id);
    let meta = tokio::fs::symlink_metadata(&path).await?;
    check_socket(&meta)?;
    if meta.mode() & 0o7777 != 0o600 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let stream = UnixStream::connect(path).await?;
    require_user(stream.peer_cred()?.uid())?;
    Ok(stream)
}

#[cfg(test)]
mod tests;
