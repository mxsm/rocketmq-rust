// Copyright 2023 The RocketMQ Rust Authors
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

use std::io::{self};
use std::path::Path;
use std::path::PathBuf;

use crate::metadata_io::sync_directory;
use crate::LocalMetadataFileSystem;
use crate::MetadataFileSystem;
use crate::RuntimeError;
use crate::RuntimeOperation;
use crate::RuntimeResult;
use chrono::Utc;
use parking_lot::Mutex;
use tracing::warn;

static LOCK: Mutex<()> = Mutex::new(());

/// Reads a file into a UTF-8 string.
pub fn file_to_string(file_name: impl AsRef<Path>) -> RuntimeResult<String> {
    let path = file_name.as_ref();
    match std::fs::read_to_string(path) {
        Ok(sr) => Ok(sr),
        Err(ref e) if e.kind() == io::ErrorKind::NotFound => {
            warn!("file not exist: {}", path.display());
            Ok(String::new())
        }
        Err(e) => Err(RuntimeError::file_io(RuntimeOperation::ReadFile, path, e)),
    }
}
/// Replaces a file with UTF-8 content, keeping the previous bytes in a sibling
/// `.bak` file.
///
/// Both files are written through the atomic metadata replacement protocol:
/// a synchronized temporary file, an atomic rename, and a parent-directory
/// synchronization where the platform supports it. Calls through this helper
/// are serialized within the process. The call blocks, so asynchronous code
/// runs it through a blocking lane such as
/// [`ChildServiceContext::metadata_io`](crate::ChildServiceContext::metadata_io),
/// or persists through a [`MetadataIoActor`](crate::MetadataIoActor).
///
/// # Errors
///
/// Returns an I/O-classified failure when the previous content cannot be read,
/// or a metadata persistence failure when either replacement fails.
pub fn string_to_file(str_content: &str, file_name: impl AsRef<Path>) -> RuntimeResult<()> {
    let _lock = LOCK.lock();

    let file_path = file_name.as_ref();
    back_up_previous_content(file_path)?;
    LocalMetadataFileSystem
        .persist_atomic(file_path, str_content.as_bytes())
        .map_err(metadata_io_error)
}

/// Returns the path of the `.bak` file that belongs to a file.
pub fn backup_path(file_name: impl AsRef<Path>) -> PathBuf {
    path_with_suffix(file_name.as_ref(), ".bak")
}

fn path_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    name.into()
}

fn back_up_previous_content(path: &Path) -> RuntimeResult<()> {
    match std::fs::read(path) {
        Ok(previous) => LocalMetadataFileSystem
            .persist_atomic(&backup_path(path), &previous)
            .map_err(metadata_io_error),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(RuntimeError::file_io(RuntimeOperation::ReadFileBackup, path, error)),
    }
}

/// A [`MetadataFileSystem`] that keeps the previous content of each file in a
/// sibling `.bak` file, as [`string_to_file`] does.
///
/// Each replacement reads the current file and writes two files. The caller
/// serializes writes to the same file, as a [`MetadataIoActor`](crate::MetadataIoActor)
/// does for each of its resources.
#[derive(Debug, Default)]
pub struct BackupMetadataFileSystem;

impl MetadataFileSystem for BackupMetadataFileSystem {
    fn persist_atomic(&self, target: &Path, bytes: &[u8]) -> RuntimeResult<()> {
        back_up_previous_content(target)?;
        LocalMetadataFileSystem.persist_atomic(target, bytes)
    }
}

/// Renames a damaged file to `<name>.corrupt-<UTC time>` and returns the new path.
///
/// The content is kept for a later analysis or repair, and the next write to
/// `file_name` cannot copy it over the `.bak` file. An earlier file that was
/// set aside is never replaced. The call blocks, as [`string_to_file`] does.
///
/// # Errors
///
/// Returns an I/O-classified failure when the file cannot be renamed or the
/// rename cannot be made durable.
pub fn set_aside_damaged_file(file_name: impl AsRef<Path>) -> RuntimeResult<PathBuf> {
    let _lock = LOCK.lock();

    let path = file_name.as_ref();
    let set_aside_error = |error| RuntimeError::file_io(RuntimeOperation::SetAsideFile, path, error);
    let base = path_with_suffix(path, &format!(".corrupt-{}", Utc::now().format("%Y%m%dT%H%M%SZ")));
    let mut target = base.clone();
    let mut number = 1;
    while target.try_exists().map_err(set_aside_error)? {
        number += 1;
        target = path_with_suffix(&base, &format!("-{number}"));
    }
    std::fs::rename(path, &target).map_err(set_aside_error)?;
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty());
    sync_directory(parent.unwrap_or(Path::new("."))).map_err(set_aside_error)?;
    Ok(target)
}

/// Wraps `error` as an internal metadata persistence failure.
///
/// The returned error has kind [`RuntimeErrorKind::Internal`](crate::RuntimeErrorKind::Internal)
/// and operation [`RuntimeOperation::PersistMetadata`].
/// The supplied error is retained as its source.
///
/// # Examples
///
/// ```
/// use std::error::Error;
/// use std::io;
/// use rocketmq_runtime::common::file_utils::metadata_io_error;
/// use rocketmq_runtime::{RuntimeErrorKind, RuntimeOperation};
///
/// let error = metadata_io_error(io::Error::from(io::ErrorKind::WriteZero));
/// assert_eq!(error.kind(), RuntimeErrorKind::Internal);
/// assert_eq!(error.operation(), RuntimeOperation::PersistMetadata);
/// let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
/// assert_eq!(source.kind(), io::ErrorKind::WriteZero);
/// ```
pub fn metadata_io_error(error: impl std::error::Error + Send + Sync + 'static) -> RuntimeError {
    RuntimeError::internal(RuntimeOperation::PersistMetadata, error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_to_string() {
        // Create a temporary file for testing
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        let file_path = temp_file.path().to_str().unwrap();

        // Write some content to the file
        let content = "Hello, World!";
        std::fs::write(file_path, content).unwrap();

        // Call the file_to_string function
        let result = file_to_string(file_path);

        // Check if the result is Ok and contains the expected content
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), content);
    }

    #[test]
    fn test_string_to_file() {
        // Create a temporary file for testing
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        let file_path = temp_file.path().to_str().unwrap();

        // Call the string_to_file function
        let content = "Hello, World!";
        let result = string_to_file(content, file_path);

        // Check if the result is Ok and the file was created with the expected content
        assert!(result.is_ok());
        assert_eq!(std::fs::read_to_string(file_path).unwrap(), content);
    }

    #[test]
    fn replacing_a_file_keeps_the_previous_content_as_a_backup() {
        let directory = tempfile::tempdir().unwrap();
        let file_path = directory.path().join("config.json");
        let backup_path = directory.path().join("config.json.bak");

        string_to_file("first", &file_path).unwrap();
        assert!(!backup_path.exists(), "a new file has no previous content to keep");

        string_to_file("second", &file_path).unwrap();
        assert_eq!(std::fs::read_to_string(&file_path).unwrap(), "second");
        assert_eq!(std::fs::read_to_string(&backup_path).unwrap(), "first");
    }

    #[test]
    fn the_backup_file_system_keeps_the_previous_content() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.json");

        BackupMetadataFileSystem.persist_atomic(&path, b"first").unwrap();
        assert!(
            !backup_path(&path).exists(),
            "a new file has no previous content to keep"
        );

        BackupMetadataFileSystem.persist_atomic(&path, b"second").unwrap();
        BackupMetadataFileSystem.persist_atomic(&path, b"third").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"third");
        assert_eq!(std::fs::read(backup_path(&path)).unwrap(), b"second");
    }

    #[test]
    fn a_damaged_file_is_renamed_and_never_replaces_an_earlier_one() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.json");

        let mut renamed = Vec::new();
        for content in ["damaged 1", "damaged 2", "damaged 3"] {
            std::fs::write(&path, content).unwrap();
            let target = set_aside_damaged_file(&path).unwrap();
            assert!(!path.exists());
            let name = target.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with("config.json.corrupt-"), "{name}");
            renamed.push((target, content));
        }
        for (target, content) in renamed {
            assert_eq!(std::fs::read_to_string(target).unwrap(), content);
        }

        let error = set_aside_damaged_file(&path).unwrap_err();
        assert_eq!(error.operation(), RuntimeOperation::SetAsideFile);
        let report = rocketmq_error::ErrorReport::new(&error);
        assert!(report.to_string().contains("config.json"), "{report}");
    }

    #[test]
    fn test_file_to_string_not_found() {
        let result = file_to_string("/nonexistent/path/file.txt");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "");
    }
}
