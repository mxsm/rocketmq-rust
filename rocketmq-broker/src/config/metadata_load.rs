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

//! Reading the metadata files of the Broker.
//!
//! A file that exists but cannot be used is never treated as missing. Its
//! backup is used instead, and the damaged file is renamed so that no later
//! write loses it. Without a usable backup the start fails and changes nothing.

use std::fmt;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use rocketmq_error::SharedError;
use rocketmq_runtime::common::file_utils;
use rocketmq_runtime::RuntimeError;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::broker_error::BrokerResult;

/// Records whether a manager holds the metadata of its file.
///
/// The table of a manager starts with defaults. Writing it before the stored
/// metadata was read would replace that metadata with the defaults, so every
/// writer checks this state first. Clones share the state, as the clones of a
/// manager share its table.
#[derive(Clone, Debug)]
pub struct MetadataLoadState {
    component: &'static str,
    loaded: Arc<AtomicBool>,
}

impl MetadataLoadState {
    /// Creates the state of metadata that was not loaded yet.
    ///
    /// `component` names the metadata in startup errors and logs.
    pub(crate) fn new(component: &'static str) -> Self {
        Self {
            component,
            loaded: Arc::default(),
        }
    }

    /// Returns the name of the metadata in startup errors and logs.
    #[must_use]
    pub fn component(&self) -> &'static str {
        self.component
    }

    /// Returns whether a load succeeded. A first start without any file counts as loaded.
    #[must_use]
    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// Allows writing the table if its load succeeded, and logs the failure otherwise.
    pub(crate) fn finish_load(&self, loaded: Result<(), MetadataLoadError>) -> Result<(), MetadataLoadError> {
        match &loaded {
            Ok(()) => self.loaded.store(true, Ordering::Release),
            Err(error) => {
                error!(component = self.component, %error, "Broker metadata cannot be loaded, its files are unchanged")
            }
        }
        loaded
    }

    /// Checks that the manager may write its table.
    ///
    /// # Errors
    ///
    /// Returns a lifecycle error when the stored metadata was not loaded.
    pub(crate) fn require_loaded(&self) -> BrokerResult<()> {
        if self.is_loaded() {
            Ok(())
        } else {
            Err(crate::broker_error::not_initialized(self.component))
        }
    }
}

/// The copy of a metadata file that was used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MetadataSource {
    /// The file itself.
    Primary,
    /// The `.bak` file, because the file is missing or damaged.
    Backup,
    /// Neither file holds anything: this is the first start.
    Empty,
}

/// Why one copy of a metadata file cannot be used.
#[derive(Debug)]
pub enum MetadataFileProblem {
    /// The file does not exist or is empty.
    Missing,
    /// The file cannot be read, or it is not UTF-8 text.
    Unreadable(io::Error),
    /// The text is not valid metadata. The error holds the line and the column.
    Invalid(serde_json::Error),
}

impl MetadataFileProblem {
    /// Returns whether the file was read, so that its content is known to be unusable.
    ///
    /// Any other read failure, such as a missing permission, says nothing about the content.
    fn is_damage(&self) -> bool {
        match self {
            Self::Missing => false,
            Self::Unreadable(error) => error.kind() == io::ErrorKind::InvalidData,
            Self::Invalid(_) => true,
        }
    }

    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Missing => None,
            Self::Unreadable(error) => Some(error),
            Self::Invalid(error) => Some(error),
        }
    }
}

impl fmt::Display for MetadataFileProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter.write_str("missing or empty"),
            Self::Unreadable(error) => write!(formatter, "unreadable: {error}"),
            Self::Invalid(error) => write!(formatter, "invalid: {error}"),
        }
    }
}

/// A failure to load the metadata of one manager.
#[derive(Debug)]
#[non_exhaustive]
pub enum MetadataLoadError {
    /// Neither the file nor its backup can be used. Both are unchanged.
    NoUsableCopy {
        /// The metadata file. Its backup has the same path with `.bak` appended.
        path: PathBuf,
        /// Why the file cannot be used.
        primary: MetadataFileProblem,
        /// Why the backup cannot be used. `None` if it was not read, because the file itself may be
        /// intact and only its reading failed.
        backup: Option<MetadataFileProblem>,
    },
    /// The backup is usable, but the damaged file cannot be renamed.
    SetAside {
        /// The damaged file.
        path: PathBuf,
        /// The reason.
        source: RuntimeError,
    },
    /// The metadata database cannot be read or written.
    Database(SharedError),
    /// The metadata was read, but a later step that needs it failed.
    Rejected {
        /// The step that failed.
        step: &'static str,
    },
}

impl fmt::Display for MetadataLoadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoUsableCopy { path, primary, backup } => {
                let (path, backup_path) = (path.display(), file_utils::backup_path(path));
                let backup_path = backup_path.display();
                write!(formatter, "{path} is {primary}; the backup {backup_path} is ")?;
                match backup {
                    Some(backup) => write!(formatter, "{backup}"),
                    None => formatter.write_str("not used"),
                }
            }
            Self::SetAside { path, source } => {
                write!(
                    formatter,
                    "the damaged file {} cannot be renamed: {source}",
                    path.display()
                )
            }
            Self::Database(source) => write!(formatter, "the metadata database cannot be used: {source}"),
            Self::Rejected { step } => write!(formatter, "the metadata was read, but this step failed: {step}"),
        }
    }
}

impl std::error::Error for MetadataLoadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NoUsableCopy { primary, backup, .. } => primary
                .source()
                .or_else(|| backup.as_ref().and_then(MetadataFileProblem::source)),
            Self::SetAside { source, .. } => Some(source),
            Self::Database(source) => Some(source),
            Self::Rejected { .. } => None,
        }
    }
}

/// Reads a metadata file, or its backup if the file is missing or damaged.
///
/// `decode` is called once for each copy that holds text, so it must not change anything when it
/// fails. A damaged file is renamed only after its backup was decoded. The call blocks.
///
/// # Errors
///
/// Returns an error when a copy exists but none can be used, when the file exists but reading it
/// fails, or when a damaged file cannot be renamed. The files are unchanged then.
pub(crate) fn read_metadata_file<T>(
    path: &Path,
    decode: impl Fn(&str) -> serde_json::Result<T>,
) -> Result<(MetadataSource, Option<T>), MetadataLoadError> {
    let primary = match read_copy(path, &decode) {
        Ok(value) => {
            info!(path = %path.display(), "Loaded metadata file");
            return Ok((MetadataSource::Primary, Some(value)));
        }
        Err(problem) => problem,
    };
    let backup_path = file_utils::backup_path(path);
    if primary.is_damage() {
        error!(path = %path.display(), problem = %primary, "Metadata file is damaged, trying its backup");
    } else if !matches!(primary, MetadataFileProblem::Missing) {
        return Err(MetadataLoadError::NoUsableCopy {
            path: path.to_owned(),
            primary,
            backup: None,
        });
    }

    match (read_copy(&backup_path, &decode), primary) {
        (Ok(value), _) => {
            // An empty file is renamed as well. The next write would copy it over the backup.
            if path.try_exists().unwrap_or(true) {
                let kept_as =
                    file_utils::set_aside_damaged_file(path).map_err(|source| MetadataLoadError::SetAside {
                        path: path.to_owned(),
                        source,
                    })?;
                warn!(
                    backup = %backup_path.display(),
                    kept_as = %kept_as.display(),
                    "Loaded the backup of a damaged metadata file, changes after the backup are lost"
                );
            } else {
                warn!(path = %path.display(), backup = %backup_path.display(), "Metadata file is missing, loaded its backup");
            }
            Ok((MetadataSource::Backup, Some(value)))
        }
        (Err(MetadataFileProblem::Missing), MetadataFileProblem::Missing) => {
            info!(path = %path.display(), "No metadata file yet");
            Ok((MetadataSource::Empty, None))
        }
        (Err(backup), primary) => Err(MetadataLoadError::NoUsableCopy {
            path: path.to_owned(),
            primary,
            backup: Some(backup),
        }),
    }
}

fn read_copy<T>(path: &Path, decode: impl Fn(&str) -> serde_json::Result<T>) -> Result<T, MetadataFileProblem> {
    let text = std::fs::read_to_string(path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => MetadataFileProblem::Missing,
        _ => MetadataFileProblem::Unreadable(error),
    })?;
    if text.trim().is_empty() {
        return Err(MetadataFileProblem::Missing);
    }
    decode(&text).map_err(MetadataFileProblem::Invalid)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::error::Error;

    use super::*;

    type Table = BTreeMap<String, i32>;
    type Loaded = Result<(MetadataSource, Option<Table>), MetadataLoadError>;
    type Files = BTreeMap<String, Vec<u8>>;

    fn decode(json: &str) -> serde_json::Result<Table> {
        serde_json::from_str(json)
    }

    /// Reads `config.json` with the given content of the file and of its backup.
    fn read(primary: Option<&[u8]>, backup: Option<&[u8]>) -> (Loaded, Files) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.json");
        for (path, content) in [(path.clone(), primary), (file_utils::backup_path(&path), backup)] {
            if let Some(content) = content {
                std::fs::write(path, content).unwrap();
            }
        }
        let result = read_metadata_file(&path, decode);
        let files = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                // The time and the number of a renamed file differ between runs.
                let name = name.split_inclusive(".corrupt-").next().unwrap().to_owned();
                (name, std::fs::read(entry.path()).unwrap())
            })
            .collect();
        (result, files)
    }

    fn files(expected: &[(&str, &[u8])]) -> Files {
        expected
            .iter()
            .map(|(name, content)| ((*name).to_owned(), content.to_vec()))
            .collect()
    }

    const GOOD: &[u8] = br#"{"a": 1}"#;
    const OLD: &[u8] = br#"{"a": 0}"#;

    #[test]
    fn a_usable_file_is_loaded_and_its_backup_is_not_read() {
        let (result, after) = read(Some(GOOD), Some(b"damaged"));

        let table = Table::from([("a".to_owned(), 1)]);
        assert_eq!(result.unwrap(), (MetadataSource::Primary, Some(table)));
        assert_eq!(after, files(&[("config.json", GOOD), ("config.json.bak", b"damaged")]));
    }

    #[test]
    fn a_damaged_file_is_renamed_and_its_backup_is_loaded() {
        let damaged: [&[u8]; 5] = [br#"{"a": 1"#, br#"{"a": "1"}"#, b"\xff\xfe", b"", b" \r\n"];
        for primary in damaged {
            let (result, after) = read(Some(primary), Some(OLD));

            let table = Table::from([("a".to_owned(), 0)]);
            assert_eq!(result.unwrap(), (MetadataSource::Backup, Some(table)), "{primary:?}");
            let expected = [("config.json.bak", OLD), ("config.json.corrupt-", primary)];
            assert_eq!(after, files(&expected));
        }
    }

    #[test]
    fn a_missing_file_is_replaced_by_its_backup_without_a_rename() {
        let (result, after) = read(None, Some(OLD));

        assert_eq!(result.unwrap().0, MetadataSource::Backup);
        assert_eq!(after, files(&[("config.json.bak", OLD)]));
    }

    #[test]
    fn missing_and_empty_files_are_a_first_start() {
        let copies: [Option<&[u8]>; 2] = [None, Some(b"")];
        for primary in copies {
            for backup in copies {
                let (result, _) = read(primary, backup);
                assert_eq!(result.unwrap(), (MetadataSource::Empty, None), "{primary:?} {backup:?}");
            }
        }
    }

    #[test]
    fn without_a_usable_copy_the_error_names_both_files_and_nothing_changes() {
        let (result, after) = read(Some(b"{\n\"a\": 1,\n\"b\": \"2\"\n}"), None);
        let error = result.unwrap_err();
        let source = error.source().unwrap().downcast_ref::<serde_json::Error>().unwrap();
        assert_eq!((source.line(), source.column()), (3, 8));
        let message = error.to_string();
        for part in [
            "config.json is invalid",
            "line 3 column 8",
            "config.json.bak is missing",
        ] {
            assert!(message.contains(part), "{message}");
        }
        assert_eq!(after, files(&[("config.json", b"{\n\"a\": 1,\n\"b\": \"2\"\n}")]));

        let (result, after) = read(None, Some(b"{"));
        let error = result.unwrap_err();
        assert!(error.source().unwrap().is::<serde_json::Error>());
        assert_eq!(after, files(&[("config.json.bak", b"{")]));

        let (result, after) = read(Some(b"\xff"), Some(b"{"));
        let error = result.unwrap_err();
        assert!(error.source().unwrap().is::<io::Error>());
        assert_eq!(after, files(&[("config.json", b"\xff"), ("config.json.bak", b"{")]));
    }

    #[test]
    fn a_file_that_cannot_be_read_is_not_replaced_by_its_backup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.json");
        // Reading a directory fails on every platform, whatever the user may access.
        std::fs::create_dir(&path).unwrap();
        std::fs::write(file_utils::backup_path(&path), OLD).unwrap();

        let error = read_metadata_file(&path, decode).unwrap_err();

        assert!(error.source().unwrap().is::<io::Error>());
        assert!(error.to_string().ends_with("config.json.bak is not used"), "{error}");
        assert!(path.is_dir());
    }

    #[test]
    fn a_table_may_only_be_written_after_a_load() {
        let state = MetadataLoadState::new("topic_config");
        let shared = state.clone();
        assert!(state.require_loaded().is_err());

        let failure = MetadataLoadError::Rejected { step: "test" };
        assert!(state.finish_load(Err(failure)).is_err());
        assert!(!shared.is_loaded());

        state.finish_load(Ok(())).unwrap();
        assert!(shared.is_loaded());
        assert!(shared.require_loaded().is_ok());
    }
}
