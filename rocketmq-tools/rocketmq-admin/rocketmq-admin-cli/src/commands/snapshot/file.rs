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

//! Local-only snapshot I/O. Keep the parent open throughout a save. Link
//! a fully synced private file into place with no replacement semantics.
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

mod private;
use private::OpenMode;
pub(crate) use private::PrivateDir;

pub(super) const LIMIT: usize = 8 * 1024 * 1024;
pub(in crate::commands) struct Destination {
    dir: platform::Directory,
    name: OsString,
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidInput.into()
}

impl Destination {
    fn locate(path: &Path) -> io::Result<Self> {
        let name = path.file_name().ok_or_else(invalid)?;
        if !path.as_os_str().as_encoded_bytes().ends_with(name.as_encoded_bytes()) {
            return Err(invalid());
        }
        let dir = platform::Directory::open(path)?;
        Ok(Self { dir, name: name.into() })
    }

    pub(in crate::commands) fn prepare(path: &Path) -> io::Result<Self> {
        let location = Self::locate(path)?;
        location.dir.require_absent(&location.name)?;
        Ok(location)
    }

    pub(in crate::commands) fn save(&self, bytes: &[u8], stopped: impl FnOnce() -> bool) -> io::Result<()> {
        if bytes.len() > LIMIT {
            return Err(invalid());
        }
        self.publish_stream(
            |file| file.write_all(bytes),
            |_| {
                if stopped() {
                    Err(io::ErrorKind::Interrupted.into())
                } else {
                    Ok(())
                }
            },
            std::convert::identity,
        )
    }

    fn publish_stream<E>(
        &self,
        write: impl FnOnce(&mut File) -> Result<(), E>,
        verify: impl FnOnce(&OsStr) -> Result<(), E>,
        map_io: fn(io::Error) -> E,
    ) -> Result<(), E> {
        let name = OsString::from(format!(".rmq-{}.tmp", uuid::Uuid::new_v4().simple()));
        let mut file = self.dir.create(&name).map_err(map_io)?;
        let cleanup = Temporary {
            dir: &self.dir,
            name: &name,
        };
        // Always close first, including the error path on Windows.
        let written = write(&mut file).and_then(|()| file.sync_all().map_err(map_io));
        drop(file);
        written?;
        verify(&name)?;
        self.dir.publish(&name, &self.name).map_err(map_io)?;
        drop(cleanup);
        Ok(())
    }
}

struct Temporary<'a> {
    dir: &'a platform::Directory,
    name: &'a OsStr,
}

impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        self.dir.cleanup(self.name);
    }
}

/// Validate the synced private stream before making it visible, without
/// buffering a whole recording or applying the single-snapshot size cap.
pub(crate) fn write_private_stream<E>(
    path: &Path,
    write: impl FnOnce(&mut File) -> Result<(), E>,
    verify: impl FnOnce(File) -> Result<(), E>,
    map_io: fn(io::Error) -> E,
) -> Result<(), E> {
    let output = Destination::prepare(path).map_err(map_io)?;
    output.publish_stream(
        write,
        |name| verify(output.dir.open_private(name).map_err(map_io)?),
        map_io,
    )
}

/// Open an existing private stream without applying the snapshot size cap.
pub(crate) fn open_private_stream(path: &Path) -> io::Result<File> {
    let location = Destination::locate(path)?;
    location.dir.open_private(&location.name)
}

pub(super) fn load(path: &Path) -> io::Result<String> {
    let location = Destination::locate(path)?;
    crate::private_file::read_limited(location.dir.open_file(&location.name)?, LIMIT)
}

#[cfg(unix)]
mod platform {
    use super::*;
    use rustix::fs::{AtFlags, Dir, Mode, OFlags, linkat, mkdirat, open, openat, statat, unlinkat};
    use rustix::process::{geteuid, getuid};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;
    use std::path::Component;

    pub(super) struct Directory(File);

    fn check_owner(metadata: &std::fs::Metadata) -> io::Result<()> {
        if getuid() != geteuid() || metadata.uid() != geteuid().as_raw() || metadata.mode() & 0o077 != 0 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn private_file(file: File) -> io::Result<File> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(invalid());
        }
        check_owner(&metadata)?;
        Ok(file)
    }

    impl Directory {
        pub(super) fn open(path: &Path) -> io::Result<Self> {
            let parent = path.parent().ok_or_else(invalid)?;
            let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let mut fd = open(if path.is_absolute() { "/" } else { "." }, flags, Mode::empty())?;
            for part in parent.components() {
                if matches!(part, Component::RootDir | Component::CurDir) {
                    continue;
                }
                fd = openat(&fd, part.as_os_str(), flags, Mode::empty())?;
            }
            Ok(Self(File::from(fd)))
        }

        pub(super) fn private_child(self, name: &OsStr, mode: OpenMode) -> io::Result<Self> {
            if matches!(mode, OpenMode::Create | OpenMode::CreateDurable) {
                match mkdirat(&self.0, name, Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let directory = File::from(openat(&self.0, name, flags, Mode::empty())?);
            check_owner(&directory.metadata()?)?;
            if matches!(mode, OpenMode::CreateDurable) {
                // A concurrent writer may have created it but not yet synced the parent.
                self.0.sync_all()?;
            }
            Ok(Self(directory))
        }

        pub(super) fn names(&self, limit: usize) -> io::Result<Vec<OsString>> {
            let mut names = Vec::new();
            for entry in Dir::read_from(&self.0)? {
                let entry = entry?;
                let name = entry.file_name().to_bytes();
                if !matches!(name, b"." | b"..") {
                    if names.len() == limit {
                        return Err(invalid());
                    }
                    names.push(OsStr::from_bytes(name).to_owned());
                }
            }
            Ok(names)
        }

        pub(super) fn open_private(&self, name: &OsStr) -> io::Result<File> {
            private_file(self.open_file(name)?)
        }

        pub(super) fn create_private(&self, name: &OsStr) -> io::Result<File> {
            private_file(self.create(name)?)
        }

        pub(super) fn remove(&self, name: &OsStr) -> io::Result<()> {
            Ok(unlinkat(&self.0, name, AtFlags::empty())?)
        }

        pub(super) fn require_absent(&self, name: &OsStr) -> io::Result<()> {
            match statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => Ok(()),
                Err(e) => Err(e.into()),
                Ok(_) => Err(io::ErrorKind::AlreadyExists.into()),
            }
        }

        pub(super) fn open_file(&self, name: &OsStr) -> io::Result<File> {
            let stat = statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if !rustix::fs::FileType::from_raw_mode(stat.st_mode).is_file() {
                return Err(invalid());
            }
            Ok(File::from(openat(
                &self.0,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )?))
        }

        pub(super) fn create(&self, name: &OsStr) -> io::Result<File> {
            Ok(File::from(openat(
                &self.0,
                name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?))
        }

        pub(super) fn publish(&self, stage: &OsStr, name: &OsStr) -> io::Result<()> {
            Ok(linkat(&self.0, stage, &self.0, name, AtFlags::empty())?)
        }

        pub(super) fn publish_durable(&self, stage: &OsStr, name: &OsStr) -> io::Result<()> {
            #[cfg(any(
                target_os = "linux",
                target_os = "android",
                target_vendor = "apple",
                target_os = "redox"
            ))]
            rustix::fs::renameat_with(&self.0, stage, &self.0, name, rustix::fs::RenameFlags::NOREPLACE)?;
            #[cfg(not(any(
                target_os = "linux",
                target_os = "android",
                target_vendor = "apple",
                target_os = "redox"
            )))]
            {
                // Use an exclusive link on platforms without rename-no-replace.
                // Fail closed if the temporary name cannot be removed.
                self.publish(stage, name)?;
                self.remove(stage)?;
            }
            self.sync()
        }

        pub(super) fn sync(&self) -> io::Result<()> {
            self.0.sync_all()
        }

        pub(super) fn cleanup(&self, name: &OsStr) {
            let _ = self.remove(name);
        }
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use crate::private_file::windows::{
        create_private, create_private_directory, create_private_stream, open_disk, verify_private,
    };
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use std::os::windows::io::AsRawHandle;
    use std::path::{Component, PathBuf, Prefix};
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, GetDriveTypeW,
        GetFileInformationByHandle, READ_CONTROL,
    };

    pub(super) struct Directory {
        path: PathBuf,
        parents: Vec<File>,
    }

    pub(super) fn normal(name: &OsStr) -> bool {
        let Some(text) = name.to_str() else { return false };
        let device = text
            .split('.')
            .next()
            .unwrap_or_default()
            .trim_end()
            .to_ascii_uppercase();
        !text.contains([':', '\0'])
            && !text.ends_with(['.', ' '])
            && !matches!(
                device.as_str(),
                "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" | "CLOCK$"
            )
            && !device
                .strip_prefix("COM")
                .or_else(|| device.strip_prefix("LPT"))
                .is_some_and(|suffix| suffix.chars().count() == 1 && "0123456789¹²³".contains(suffix))
    }

    fn protected_file(file: File) -> io::Result<File> {
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: The file handle remains live and info is writable for the call.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if !file.metadata()?.is_file()
            || info.nNumberOfLinks != 1
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        {
            return Err(invalid());
        }
        verify_private(file)
    }

    impl Directory {
        pub(super) fn open(path: &Path) -> io::Result<Self> {
            if path
                .components()
                .any(|part| matches!(part,Component::Normal(name) if !normal(name)))
                || (!path.is_absolute()
                    && (path.has_root() || matches!(path.components().next(), Some(Component::Prefix(_)))))
            {
                return Err(invalid());
            }
            let full = std::env::current_dir()?.join(path);
            let mut parts = full.components();
            let Some(Component::Prefix(prefix)) = parts.next() else {
                return Err(invalid());
            };
            let Prefix::Disk(drive) = prefix.kind() else {
                return Err(invalid());
            };
            let root = [u16::from(drive), 58, 92, 0];
            // SAFETY: root is a NUL-terminated local drive root. Only fixed,
            // removable or RAM disks are eligible. Exclude mapped shares.
            if !matches!(unsafe { GetDriveTypeW(root.as_ptr()) }, 2 | 3 | 6) {
                return Err(invalid());
            }
            let mut parent = PathBuf::new();
            let mut parents = Vec::new();
            for part in full.parent().ok_or_else(invalid)?.components() {
                parent.push(part.as_os_str());
                if !matches!(part, Component::Normal(_)) {
                    continue;
                }
                // No FILE_SHARE_DELETE: an already validated directory cannot
                // be replaced by a junction while a descendant is in use.
                let dir = File::options()
                    .access_mode(FILE_READ_ATTRIBUTES)
                    .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
                    .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                    .open(&parent)?;
                let meta = dir.metadata()?;
                if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(invalid());
                }
                parents.push(dir);
            }
            Ok(Self { path: parent, parents })
        }

        pub(super) fn private_child(mut self, name: &OsStr, mode: OpenMode) -> io::Result<Self> {
            self.path.push(name);
            if matches!(mode, OpenMode::Create | OpenMode::CreateDurable) {
                match create_private_directory(&self.path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(e),
                }
            }
            let directory = File::options()
                .access_mode(FILE_READ_ATTRIBUTES | READ_CONTROL)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .open(&self.path)?;
            let metadata = directory.metadata()?;
            if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(invalid());
            }
            self.parents.push(verify_private(directory)?);
            Ok(self)
        }

        pub(super) fn names(&self, limit: usize) -> io::Result<Vec<OsString>> {
            std::fs::read_dir(&self.path)?
                .enumerate()
                .map(|(i, entry)| {
                    if i == limit {
                        Err(invalid())
                    } else {
                        entry.map(|item| item.file_name())
                    }
                })
                .collect()
        }

        pub(super) fn open_private(&self, name: &OsStr) -> io::Result<File> {
            let file = File::options()
                .read(true)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .open(self.path.join(name))?;
            protected_file(file)
        }

        pub(super) fn create_private(&self, name: &OsStr) -> io::Result<File> {
            protected_file(create_private_stream(&self.path.join(name))?)
        }

        pub(super) fn remove(&self, name: &OsStr) -> io::Result<()> {
            std::fs::remove_file(self.path.join(name))
        }

        pub(super) fn require_absent(&self, name: &OsStr) -> io::Result<()> {
            match self.path.join(name).symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
                Ok(_) => Err(io::ErrorKind::AlreadyExists.into()),
            }
        }
        pub(super) fn open_file(&self, name: &OsStr) -> io::Result<File> {
            open_disk(&self.path.join(name))
        }
        pub(super) fn create(&self, name: &OsStr) -> io::Result<File> {
            create_private(&self.path.join(name))
        }
        pub(super) fn publish(&self, stage: &OsStr, name: &OsStr) -> io::Result<()> {
            std::fs::hard_link(self.path.join(stage), self.path.join(name))
        }
        pub(super) fn publish_durable(&self, stage: &OsStr, name: &OsStr) -> io::Result<()> {
            use std::os::windows::ffi::OsStrExt;
            use windows_sys::Win32::Storage::FileSystem::{MOVEFILE_WRITE_THROUGH, MoveFileExW};

            let wide = |child: &OsStr| {
                self.path
                    .join(child)
                    .as_os_str()
                    .encode_wide()
                    .chain([0])
                    .collect::<Vec<u16>>()
            };
            let source = wide(stage);
            let target = wide(name);
            // SAFETY: Both validated, NUL-terminated paths are live throughout
            // the same-directory move. No replace or copy flag is supplied.
            if unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), MOVEFILE_WRITE_THROUGH) } == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        pub(super) fn cleanup(&self, name: &OsStr) {
            let _ = self.remove(name);
        }
    }
}

#[cfg(not(any(unix, windows)))]
mod platform {
    use super::*;
    pub(super) struct Directory;
    impl Directory {
        pub(super) fn private_child(self, _: &OsStr, _: OpenMode) -> io::Result<Self> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn names(&self, _: usize) -> io::Result<Vec<OsString>> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn open_private(&self, _: &OsStr) -> io::Result<File> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn create_private(&self, _: &OsStr) -> io::Result<File> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn remove(&self, _: &OsStr) -> io::Result<()> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn open(_: &Path) -> io::Result<Self> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn require_absent(&self, _: &OsStr) -> io::Result<()> {
            Err(invalid())
        }
        pub(super) fn open_file(&self, _: &OsStr) -> io::Result<File> {
            Err(invalid())
        }
        pub(super) fn create(&self, _: &OsStr) -> io::Result<File> {
            Err(invalid())
        }
        pub(super) fn publish(&self, _: &OsStr, _: &OsStr) -> io::Result<()> {
            Err(invalid())
        }
        pub(super) fn publish_durable(&self, _: &OsStr, _: &OsStr) -> io::Result<()> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn cleanup(&self, _: &OsStr) {}
    }
}

#[cfg(test)]
mod private_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn snapshot_publication_is_private_exclusive_and_cleans_up_on_late_stop_or_race() {
        let dir = std::env::temp_dir().join(format!("snapshot-test-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("private 交接.json");
        let destination = Destination::prepare(&path).unwrap();
        assert!(destination.save(b"cancelled", || true).is_err());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        assert!(destination.save(&vec![0; LIMIT + 1], || false).is_err());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        // A different writer wins after preflight. Its file must survive.
        fs::write(&path, "winner").unwrap();
        assert!(destination.save(b"loser", || false).is_err());
        assert_eq!(load(&path).unwrap(), "winner");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_file(&path).unwrap();
        destination.save(b"private", || false).unwrap();
        drop(destination);
        assert_eq!(crate::private_file::read(&path, LIMIT).unwrap(), "private");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_file(&path).unwrap();
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn snapshot_rejects_links_to_files_or_parents_and_special_files() {
        use std::os::unix::fs::symlink;
        let dir = std::env::temp_dir().join(format!("snapshot-test-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir(&dir).unwrap();
        let regular = dir.join("snapshot.json");
        fs::write(&regular, "safe").unwrap();
        let file = dir.join("link");
        let parent = dir.join("alias");
        symlink(&regular, &file).unwrap();
        symlink(&dir, &parent).unwrap();
        for path in [&file, &parent.join("snapshot.json"), Path::new("/dev/null"), &dir] {
            assert!(load(path).is_err());
            assert!(Destination::prepare(path).is_err());
        }
        assert!(Destination::prepare(&parent.join("new.json")).is_err());
        for path in [file, parent, regular] {
            fs::remove_file(path).unwrap();
        }
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    #[cfg(windows)]
    fn snapshot_rejects_windows_devices_shares_and_streams_before_access() {
        for path in [
            r"\\server\share\file.json",
            r"\\?\C:\evidence.json",
            r"\\.\pipe\test",
            r"data.json:stream",
            "nul.json",
            "COM1",
            "prn.txt",
            "CONOUT$",
            "LPT².txt",
            r"C:local.json",
        ] {
            assert!(Destination::locate(Path::new(path)).is_err(), "{path}");
        }
    }
}
