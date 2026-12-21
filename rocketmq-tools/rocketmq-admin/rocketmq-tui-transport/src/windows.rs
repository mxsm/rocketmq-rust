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

//! A local named pipe and a delete-on-close discovery record. Construct the
//! pipe name only from the protocol's canonical, random session identifier.
mod security;

use std::fs::{self, File};
use std::io::{self, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Path, PathBuf, Prefix};
use std::ptr::null_mut;

use rocketmq_tui_protocol::SessionId;
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions};
use tokio::sync::Mutex;
use windows_sys::Win32::Foundation::{GENERIC_WRITE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{
    CreateDirectoryW, CreateFileW, GetDriveTypeW, GetFileType, CREATE_NEW, DELETE, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_DELETE_ON_CLOSE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
    FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TYPE_DISK, SECURITY_IDENTIFICATION,
};
use windows_sys::Win32::System::Pipes::{GetNamedPipeClientProcessId, GetNamedPipeServerProcessId};
use windows_sys::Win32::System::WindowsProgramming::DRIVE_FIXED;

use security::User;

pub(crate) type ServerStream = NamedPipeServer;
pub(crate) type ClientStream = NamedPipeClient;

pub(crate) struct Record {
    pub(super) file: File,
}

fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}

fn pipe_name(id: &SessionId) -> String {
    format!(r"\\.\pipe\rocketmq-admin-tui-{}", id.as_str())
}

pub(crate) struct Listener {
    name: String,
    owner: User,
    next: Mutex<ServerStream>,
}

fn new_pipe(name: &str, owner: &User, first: bool) -> io::Result<ServerStream> {
    owner.create(|attrs| {
        let mut options = ServerOptions::new();
        options.first_pipe_instance(first).reject_remote_clients(true);
        // SAFETY: create supplies live, non-inheritable attributes for this
        // synchronous CreateNamedPipeW call. Tokio does not retain the pointer.
        unsafe { options.create_with_security_attributes_raw(name, std::ptr::from_mut(attrs).cast()) }
    })
}

impl Listener {
    pub(super) fn publish(&self, path: &Path, bytes: &[u8]) -> io::Result<Record> {
        publish(path, bytes)
    }

    pub(crate) fn bind(_dir: &Path, id: &SessionId) -> io::Result<Self> {
        let name = pipe_name(id);
        let owner = User::current()?;
        let next = new_pipe(&name, &owner, true)?;
        Ok(Self {
            name,
            owner,
            next: Mutex::new(next),
        })
    }

    pub(crate) async fn accept(&self) -> io::Result<ServerStream> {
        let mut pending = self.next.lock().await;
        let result = pending.connect().await;
        // Keep the name claimed, even when a client disconnects before
        // ConnectNamedPipe completes or fails the same-user check.
        let next = new_pipe(&self.name, &self.owner, false)?;
        let stream = std::mem::replace(&mut *pending, next);
        drop(pending);
        result?;
        let mut pid = 0;
        // SAFETY: the connected pipe stays open and pid is a writable output.
        if unsafe { GetNamedPipeClientProcessId(stream.as_raw_handle(), &mut pid) } == 0 {
            return Err(denied());
        }
        self.owner.check_peer(pid)?;
        Ok(stream)
    }
}

/// The pipe's security is checked when it is opened in [`connect`].
pub(crate) fn check_endpoint(_dir: &Path, _id: &SessionId) -> io::Result<()> {
    Ok(())
}

pub(crate) async fn connect(_dir: &Path, id: &SessionId) -> io::Result<ClientStream> {
    let stream = ClientOptions::new()
        .security_qos_flags(SECURITY_IDENTIFICATION)
        .open(pipe_name(id))?;
    let mut pid = 0;
    // SAFETY: the connected pipe stays open and pid is a writable output.
    if unsafe { GetNamedPipeServerProcessId(stream.as_raw_handle(), &mut pid) } == 0 {
        return Err(denied());
    }
    let owner = User::current()?;
    owner.check_peer(pid)?;
    owner.check_private(&stream)?;
    Ok(stream)
}

fn terminated(path: &Path) -> io::Result<Vec<u16>> {
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(denied());
    }
    name.push(0);
    Ok(name)
}

fn check_parent(path: &Path) -> io::Result<()> {
    // Reject UNC, NT namespaces, alternate streams and mapped drives before
    // accessing any directory. Walk from the root to reject junctions early.
    if !path.is_absolute()
        || !matches!(path.components().next(), Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_)))
        || path.components().any(|part| match part {
            Component::ParentDir => true,
            Component::Normal(s) => s.as_encoded_bytes().contains(&b':'),
            _ => false,
        })
    {
        return Err(denied());
    }
    let ancestors: Vec<_> = path.ancestors().collect();
    let root = terminated(ancestors.last().ok_or_else(denied)?)?;
    // SAFETY: the drive root is NUL-terminated and stays live during this call.
    if unsafe { GetDriveTypeW(root.as_ptr()) } != DRIVE_FIXED {
        return Err(denied());
    }
    for ancestor in ancestors.into_iter().rev() {
        let metadata = fs::symlink_metadata(ancestor)?;
        if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(denied());
        }
    }
    Ok(())
}

pub(crate) fn directory(create: bool) -> io::Result<PathBuf> {
    let parent = PathBuf::from(std::env::var_os("LOCALAPPDATA").ok_or_else(denied)?);
    check_parent(&parent)?;
    let path = parent.join("rocketmq-tui-sessions");
    let owner = User::current()?;
    if create {
        let name = terminated(&path)?;
        owner.create(|attrs| {
            // SAFETY: name is NUL-terminated, attrs and its descriptor remain
            // valid for the synchronous directory creation.
            if unsafe { CreateDirectoryW(name.as_ptr(), attrs) } == 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::AlreadyExists {
                    return Err(error);
                }
            }
            Ok(())
        })?;
    }
    open_private(&path, true, &owner)?;
    Ok(path)
}

fn open_private(path: &Path, directory: bool, owner: &User) -> io::Result<File> {
    let flags = FILE_FLAG_OPEN_REPARSE_POINT | if directory { FILE_FLAG_BACKUP_SEMANTICS } else { 0 };
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(flags)
        .open(path)?;
    let meta = file.metadata()?;
    // SAFETY: file owns this handle until after the type check.
    if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK
        || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || meta.is_dir() != directory
    {
        return Err(denied());
    }
    owner.check_private(&file)?;
    Ok(file)
}

pub(crate) fn open_record(path: &Path) -> io::Result<File> {
    open_private(path, false, &User::current()?)
}

pub(crate) fn publish(path: &Path, bytes: &[u8]) -> io::Result<Record> {
    let name = terminated(path)?;
    let owner = User::current()?;
    let mut file = owner.create(|attrs| {
        // SAFETY: name is NUL-terminated and attrs remains valid for CreateFileW.
        // CREATE_NEW excludes replacements. The kernel removes only this file
        // when the last handle closes, including after a failed write or a crash.
        let handle = unsafe {
            CreateFileW(
                name.as_ptr(),
                GENERIC_WRITE | DELETE,
                FILE_SHARE_READ,
                attrs,
                CREATE_NEW,
                FILE_FLAG_DELETE_ON_CLOSE | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: CreateFileW transferred one owned handle to this new file.
        Ok(unsafe { File::from_raw_handle(handle) })
    })?;
    owner.check_private(&file)?;
    file.write_all(bytes)?;
    Ok(Record { file })
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn session() -> SessionId {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).unwrap();
        SessionId::from_bytes(bytes)
    }

    #[test]
    fn discovery_requires_a_local_absolute_directory() {
        for path in [
            r"relative",
            r"\\host\share",
            r"\\?\C:\users",
            r"C:\users\..",
            r"C:\users:stream",
        ] {
            assert_eq!(
                check_parent(Path::new(path)).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
    }

    #[test]
    fn record_is_exclusive_and_removed_by_handle() {
        let dir = directory(true).unwrap();
        let path = dir.join(format!("{}.test", session().as_str()));
        let guard = publish(&path, b"window").unwrap();
        assert!(publish(&path, b"replacement").is_err());
        assert!(fs::remove_file(&path).is_err());
        let mut data = String::new();
        open_record(&path).unwrap().read_to_string(&mut data).unwrap();
        assert_eq!(data, "window");
        drop(guard);
        assert!(!path.try_exists().unwrap());
    }

    #[tokio::test]
    async fn pipe_is_exclusive_and_rejects_the_default_dacl() {
        let dir = Path::new("");
        let id = session();
        let listener = Listener::bind(dir, &id).unwrap();
        assert!(Listener::bind(dir, &id).is_err());
        listener.owner.check_private(&*listener.next.lock().await).unwrap();
        drop(listener);

        // The default pipe descriptor also grants access to other principals.
        // A matching process user alone cannot authorize this endpoint.
        let id = session();
        let _default = ServerOptions::new()
            .first_pipe_instance(true)
            .create(pipe_name(&id))
            .unwrap();
        assert_eq!(
            connect(dir, &id).await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
