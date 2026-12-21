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

//! Small local artifacts whose integrity determines where credentials can go.
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

#[cfg(windows)]
pub mod windows;

/// Validate and read the same handle. The metadata length is only an early
/// rejection: the read itself remains capped even if the file grows.
///
/// # Errors
/// Rejects relative paths, non-private or invalid files, and failed reads.
pub fn read(path: &Path, limit: usize) -> io::Result<String> {
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    read_limited(open_private(path)?, limit)
}

/// Reads an already opened, caller-validated handle with a strict byte cap.
/// Snapshot readers use this after checking their own directory and handle.
///
/// # Errors
/// Rejects non-regular files, oversized or non-UTF-8 content, and failed reads.
pub fn read_limited(file: File, limit: usize) -> io::Result<String> {
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut text = String::new();
    file.take((limit as u64).saturating_add(1)).read_to_string(&mut text)?;
    if text.len() > limit {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(text)
}

#[cfg(unix)]
fn open_private(path: &Path) -> io::Result<File> {
    use rustix::fs::{open, Mode, OFlags};
    use rustix::process::{geteuid, getuid};
    use std::os::unix::fs::MetadataExt;

    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = file.metadata()?;
    if getuid() != geteuid() || metadata.uid() != geteuid().as_raw() || metadata.mode() & 0o077 != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(file)
}

#[cfg(windows)]
use windows::open_private;

#[cfg(not(any(unix, windows)))]
fn open_private(_: &Path) -> io::Result<File> {
    Err(io::ErrorKind::Unsupported.into())
}
