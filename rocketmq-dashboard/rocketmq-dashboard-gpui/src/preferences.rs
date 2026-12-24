// Copyright 2025 The RocketMQ Rust Authors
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

//! Per-profile UI preferences available before a database or operator session exists.
//!
//! Each preference is one small file next to the configuration file.

use std::{
    fs,
    io::{self, Read as _, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
};

use gpui::Global;
use parking_lot::Mutex;
use rocketmq_runtime::ChildServiceContext;
use tokio::sync::oneshot;

/// A UI choice stored as a short tag.
pub(crate) trait Preference: Copy + Send + Sync + 'static {
    /// Extension added to the configuration file name.
    const EXTENSION: &'static str;

    /// Reads a stored tag. Unknown tags give the default choice.
    fn from_tag(tag: &str) -> Self;

    fn tag(self) -> &'static str;
}

#[derive(Clone)]
pub(crate) struct Preferences<T: Preference> {
    file: Arc<PreferenceFile<T>>,
    context: ChildServiceContext,
}

impl<T: Preference> Global for Preferences<T> {}

struct PreferenceFile<T> {
    path: PathBuf,
    pending: Mutex<Option<T>>,
    writer: Mutex<()>,
}

impl<T: Preference> Preferences<T> {
    pub(crate) fn new(config_path: &Path, context: ChildServiceContext) -> Self {
        Self {
            file: Arc::new(PreferenceFile::new(config_path.with_added_extension(T::EXTENSION))),
            context,
        }
    }

    pub(crate) fn load(&self) -> T {
        self.file.load()
    }

    /// Schedules a write of the latest choice.
    ///
    /// The receiver yields whether the write succeeded. It fails to receive when the write was
    /// never scheduled or was cancelled.
    pub(crate) fn save(&self, choice: T) -> oneshot::Receiver<bool> {
        *self.file.pending.lock() = Some(choice);
        let (report, outcome) = oneshot::channel();
        let file = self.file.clone();
        let context = self.context.clone();
        let result = self
            .context
            .task_spawner()
            .spawn_cancellable_service("save-preference", async move {
                let saved = matches!(
                    context
                        .metadata_io()
                        .spawn_io("save-preference", move || file.flush())
                        .await,
                    Ok(Ok(()))
                );
                if !saved {
                    tracing::warn!(preference = T::EXTENSION, "Could not save the dashboard preference");
                }
                // The caller may not need the outcome.
                let _ = report.send(saved);
            });
        if result.is_err() {
            tracing::warn!(
                preference = T::EXTENSION,
                "Could not schedule the dashboard preference write"
            );
        }
        outcome
    }

    /// Drain a last selection when the window closes immediately after a choice.
    pub(crate) fn flush(&self) {
        if self.file.flush().is_err() {
            tracing::warn!(
                preference = T::EXTENSION,
                "Could not save the dashboard preference on exit"
            );
        }
    }
}

impl<T: Preference> PreferenceFile<T> {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            pending: Mutex::new(None),
            writer: Mutex::new(()),
        }
    }

    fn load(&self) -> T {
        const MAX_TAG_BYTES: u64 = 32;
        let read = || -> io::Result<String> {
            let meta = fs::metadata(&self.path)?;
            if !meta.is_file() || meta.len() > MAX_TAG_BYTES {
                return Ok(String::new());
            }
            let mut tag = String::new();
            fs::File::open(&self.path)?
                .take(MAX_TAG_BYTES + 1)
                .read_to_string(&mut tag)?;
            Ok(tag)
        };
        let tag = read()
            .ok()
            .filter(|tag| tag.len() <= MAX_TAG_BYTES as usize)
            .unwrap_or_default();
        T::from_tag(tag.trim())
    }

    fn flush(&self) -> io::Result<()> {
        // Only background writes and process shutdown serialize here. The GUI only sets pending.
        let _writer = self.writer.lock();
        let Some(choice) = self.pending.lock().take() else {
            return Ok(());
        };
        let result = self.write(choice);
        if result.is_err() {
            self.pending.lock().get_or_insert(choice);
        }
        result
    }

    fn write(&self, choice: T) -> io::Result<()> {
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(choice.tag().as_bytes())?;
        tmp.persist(&self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use gpui_component::ThemeMode;

    use super::*;
    use crate::i18n::Language;

    fn assert_round_trip<T: Preference + PartialEq + Debug>(default: T, other: T) {
        let root = tempfile::tempdir().unwrap();
        let file = PreferenceFile::<T>::new(root.path().join("config.json.preference"));
        assert_eq!(file.load(), default);
        fs::write(&file.path, other.tag().to_owned() + &" ".repeat(1024)).unwrap();
        assert_eq!(file.load(), default);
        fs::write(&file.path, "unsupported").unwrap();
        assert_eq!(file.load(), default);
        fs::write(&file.path, [0xFF, 0xFE]).unwrap();
        assert_eq!(file.load(), default);
        *file.pending.lock() = Some(other);
        file.flush().unwrap();
        assert_eq!(PreferenceFile::<T>::new(file.path.clone()).load(), other);
        *file.pending.lock() = Some(default);
        file.flush().unwrap();
        assert_eq!(file.load(), default);
    }

    #[test]
    fn defaults_recovers_and_persists_the_latest_choice() {
        assert_round_trip(Language::English, Language::SimplifiedChinese);
        assert_round_trip(ThemeMode::Dark, ThemeMode::Light);
    }

    #[test]
    fn failed_write_keeps_the_latest_choice_for_the_next_flush() {
        let root = tempfile::tempdir().unwrap();
        let blocked = root.path().join("blocked");
        fs::write(&blocked, "not a directory").unwrap();
        let file = PreferenceFile::new(blocked.join("config.json.theme"));

        *file.pending.lock() = Some(ThemeMode::Light);
        assert!(file.flush().is_err());
        assert_eq!(file.load(), ThemeMode::Dark);

        fs::remove_file(&blocked).unwrap();
        file.flush().unwrap();
        assert_eq!(file.load(), ThemeMode::Light);
    }
}
