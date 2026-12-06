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

//! Per-profile UI preference available before a database or operator session exists.

use std::{
    fs,
    io::{self, Read as _, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
};

use gpui::Global;
use parking_lot::Mutex;
use rocketmq_runtime::ChildServiceContext;

use super::Language;

#[derive(Clone)]
pub(crate) struct Preferences {
    file: Arc<PreferenceFile>,
    context: ChildServiceContext,
}

impl Global for Preferences {}

struct PreferenceFile {
    path: PathBuf,
    pending: Mutex<Option<Language>>,
    writer: Mutex<()>,
}

impl Preferences {
    pub(crate) fn new(config_path: &Path, context: ChildServiceContext) -> Self {
        Self {
            file: Arc::new(PreferenceFile::new(config_path.with_added_extension("locale"))),
            context,
        }
    }

    pub(crate) fn load(&self) -> Language {
        self.file.load()
    }

    pub(super) fn save(&self, language: Language) {
        *self.file.pending.lock() = Some(language);
        let file = self.file.clone();
        let context = self.context.clone();
        let result = self
            .context
            .task_spawner()
            .spawn_cancellable_service("save-language", async move {
                if !matches!(
                    context
                        .metadata_io()
                        .spawn_io("save-language", move || file.flush())
                        .await,
                    Ok(Ok(()))
                ) {
                    tracing::warn!("Could not save the dashboard language preference");
                }
            });
        if result.is_err() {
            tracing::warn!("Could not schedule the dashboard language preference write");
        }
    }

    /// Drain a last selection when the window closes immediately after choosing a language.
    pub(crate) fn flush(&self) {
        if self.file.flush().is_err() {
            tracing::warn!("Could not save the dashboard language preference on exit");
        }
    }
}

impl PreferenceFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            pending: Mutex::new(None),
            writer: Mutex::new(()),
        }
    }

    fn load(&self) -> Language {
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
        read()
            .ok()
            .filter(|tag| tag.len() <= MAX_TAG_BYTES as usize)
            .map_or(Language::English, |tag| Language::from_tag(tag.trim()))
    }

    fn flush(&self) -> io::Result<()> {
        // Only background writes and process shutdown serialize here. The GUI only sets pending.
        let _writer = self.writer.lock();
        let Some(language) = self.pending.lock().take() else {
            return Ok(());
        };
        let result = self.write(language);
        if result.is_err() {
            self.pending.lock().get_or_insert(language);
        }
        result
    }

    fn write(&self, language: Language) -> io::Result<()> {
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(language.tag().as_bytes())?;
        tmp.persist(&self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_recovers_and_persists_the_latest_choice() {
        let root = tempfile::tempdir().unwrap();
        let file = PreferenceFile::new(root.path().join("config.json.locale"));
        assert_eq!(file.load(), Language::English);
        fs::write(&file.path, "zh-CN".to_owned() + &" ".repeat(1024)).unwrap();
        assert_eq!(file.load(), Language::English);
        fs::write(&file.path, "unsupported").unwrap();
        assert_eq!(file.load(), Language::English);
        *file.pending.lock() = Some(Language::SimplifiedChinese);
        file.flush().unwrap();
        assert_eq!(
            PreferenceFile::new(file.path.clone()).load(),
            Language::SimplifiedChinese
        );
        *file.pending.lock() = Some(Language::English);
        file.flush().unwrap();
        assert_eq!(file.load(), Language::English);
    }
}
