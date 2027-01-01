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

//! A durable list of queue moves, followed by one synced byte per completed
//! queue. Renames are idempotent between checkpoints. Publish metadata v3
//! only after the moved files and both index generations pass recovery.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use crate::config::{TieredLayout, TieredStoreConfig};
use crate::error;
use crate::file::path_codec::{self, component, index_key, offset_name, INDEX};
use crate::metadata::JsonMetadataStore;
use crate::provider::posix_file_segment::is_symlink_or_reparse;
use crate::store::TieredStoreIdentity;

const OP: StoreOperation = StoreOperation::Load;
const SNAPSHOT: &str = "tieredStoreMetadata.json";
const ACTIVE: &str = "tiered-index";
const JOURNAL: &str = "tiered-layout-migration.journal";

pub(crate) struct Layout {
    local: PathBuf,
    explicit: Option<PathBuf>,
    namespace: String,
    prefix: OnceLock<String>,
    migrating: AtomicBool,
    #[cfg(test)]
    pub(crate) interrupt: std::sync::atomic::AtomicUsize,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Moves {
    destination: PathBuf,
    queues: Vec<(String, i32)>,
    indexes: Vec<String>,
    active: bool,
    metadata: bool,
}

fn corrupt() -> StoreError {
    error::state_corrupted(OP)
}

fn io(e: std::io::Error) -> StoreError {
    error::io_failed(OP, e)
}

async fn rename_path(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        crate::provider::posix_file_segment::rename_path(from, to)
    }
    #[cfg(not(windows))]
    {
        fs::rename(from, to).await
    }
}

pub(crate) async fn sync_directory(path: &Path) -> Result<(), StoreError> {
    // On Windows the write-through rename already makes the entry durable.
    #[cfg(unix)]
    fs::File::open(path).await.map_err(io)?.sync_all().await.map_err(io)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

// Do not follow a link or junction when inspecting or moving a legacy tree.
async fn exists(path: &Path) -> Result<bool, StoreError> {
    match fs::symlink_metadata(path).await {
        Ok(meta) if is_symlink_or_reparse(&meta) => Err(error::request_invalid(OP)),
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io(e)),
    }
}

async fn ensure_dir(path: &Path) -> Result<(), StoreError> {
    let mut missing = Vec::new();
    for parent in path.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        if !exists(parent).await? {
            missing.push(parent);
        }
    }
    for directory in missing.into_iter().rev() {
        match fs::create_dir(directory).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                exists(directory).await?;
            }
            Err(e) => return Err(io(e)),
        }
        if let Some(parent) = directory.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_directory(parent).await?;
        }
    }
    Ok(())
}

async fn entries(path: &Path, directories: bool) -> Result<Vec<String>, StoreError> {
    let mut result = Vec::new();
    if exists(path).await? {
        let mut list = fs::read_dir(path).await.map_err(io)?;
        while let Some(entry) = list.next_entry().await.map_err(io)? {
            let kind = entry.file_type().await.map_err(io)?;
            if (!directories || kind.is_dir()) && !kind.is_symlink() {
                if let Some(name) = entry.file_name().to_str().filter(|s| component(s)) {
                    result.push(name.to_owned());
                }
            }
        }
    }
    result.sort_unstable();
    Ok(result)
}

// A legacy queue can share a root with unrelated local store trees.
// Only move complete directories containing recognized tiered segments.
async fn validate_queue(path: &Path) -> Result<(), StoreError> {
    let mut types = fs::read_dir(path).await.map_err(io)?;
    while let Some(dir) = types.next_entry().await.map_err(io)? {
        if !matches!(dir.file_name().to_str(), Some("commitlog" | "consumequeue")) || !exists(&dir.path()).await? {
            return Err(corrupt());
        }
        let mut files = fs::read_dir(dir.path()).await.map_err(io)?;
        while let Some(file) = files.next_entry().await.map_err(io)? {
            let meta = fs::symlink_metadata(file.path()).await.map_err(io)?;
            let name = file.file_name();
            let name = name.to_str().ok_or_else(corrupt)?;
            if !meta.is_file()
                || is_symlink_or_reparse(&meta)
                || name.len() != 20
                || !name.bytes().all(|b| b.is_ascii_digit())
                || name.parse::<u64>().is_err()
            {
                return Err(corrupt());
            }
        }
    }
    Ok(())
}

async fn relocate(from: &Path, to: &Path) -> Result<(), StoreError> {
    let parent = to.parent().ok_or_else(corrupt)?;
    ensure_dir(parent).await?;
    match (exists(from).await?, exists(to).await?) {
        (true, false) => rename_path(from, to).await.map_err(io)?,
        (false, true) => {} // A restart between rename and journal sync.
        _ => return Err(corrupt()),
    }
    sync_directory(parent).await?;
    sync_directory(from.parent().ok_or_else(corrupt)?).await
}

impl Layout {
    pub(crate) fn plan(
        config: &TieredStoreConfig,
        identity: &TieredStoreIdentity,
    ) -> Result<Option<Arc<Self>>, StoreError> {
        if config.storage_provider_id != "posix" {
            return Ok(None);
        }
        if config.tiered_layout == TieredLayout::Legacy {
            tracing::warn!("tieredLayout=legacy keeps unscoped paths, use a dedicated root for each broker");
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            local: config.store_path_root_dir.clone(),
            explicit: config.tiered_store_file_path.clone(),
            namespace: path_codec::namespace(identity)?,
            prefix: OnceLock::new(),
            migrating: AtomicBool::new(false),
            #[cfg(test)]
            interrupt: std::sync::atomic::AtomicUsize::new(0),
        })))
    }

    pub(crate) fn state_root(&self) -> PathBuf {
        self.local.join("tiered").join(&self.namespace)
    }

    pub(crate) fn prefix(&self) -> Result<&str, StoreError> {
        self.prefix.get().map(String::as_str).ok_or_else(corrupt)
    }

    pub(crate) fn data_root(&self) -> Result<PathBuf, StoreError> {
        Ok(self.explicit.as_ref().unwrap_or(&self.local).join(self.prefix()?))
    }

    fn journal(&self) -> PathBuf {
        self.local.join("config").join(JOURNAL)
    }

    async fn discover(&self) -> Result<Option<Moves>, StoreError> {
        let config = self.local.join("config");
        let metadata = exists(&config.join(SNAPSHOT)).await?;
        let active = exists(&config.join(ACTIVE)).await?;
        let mut queues = Vec::new();
        // Include queues created after the most recent metadata flush. Do not
        // recurse through local CommitLog or consume queue data files.
        for topic in entries(&self.local, true).await? {
            let dir = self.local.join(&topic);
            for id in entries(&dir, true).await? {
                let Ok(queue) = id.parse::<i32>() else { continue };
                if queue < 0 || id != queue.to_string() {
                    continue;
                }
                let old = dir.join(id);
                let types = entries(&old, false).await?;
                if types
                    .iter()
                    .any(|name| matches!(name.as_str(), "commitlog" | "consumequeue"))
                {
                    validate_queue(&old).await?;
                    queues.push((topic.clone(), queue));
                }
            }
        }
        let indexes: Vec<_> = entries(&self.local.join("index"), false)
            .await?
            .into_iter()
            .filter(|name| index_key(name))
            .collect();
        if queues.is_empty() && indexes.is_empty() && !metadata && !active {
            return Ok(None);
        }
        Ok(Some(Moves {
            destination: self.explicit.as_ref().unwrap_or(&self.local).join(&self.namespace),
            queues,
            indexes,
            active,
            metadata,
        }))
    }

    async fn write_plan(&self, moves: &Moves) -> Result<(), StoreError> {
        let journal = self.journal();
        let dir = self.local.join("config");
        ensure_dir(&dir).await?;
        let temp = journal.with_extension("tmp");
        exists(&temp).await?;
        let mut file = fs::File::create(&temp).await.map_err(io)?;
        let mut bytes = serde_json::to_vec(moves).map_err(|_| corrupt())?;
        bytes.push(b'\n');
        file.write_all(&bytes).await.map_err(io)?;
        file.sync_all().await.map_err(io)?;
        drop(file);
        rename_path(&temp, &journal).await.map_err(io)?;
        sync_directory(&dir).await
    }

    async fn read_plan(&self) -> Result<(Moves, usize), StoreError> {
        let bytes = fs::read(self.journal()).await.map_err(io)?;
        let split = bytes.iter().position(|b| *b == b'\n').ok_or_else(corrupt)?;
        let moves: Moves = serde_json::from_slice(&bytes[..split]).map_err(|_| corrupt())?;
        let done = &bytes[split + 1..];
        if done.len() > moves.queues.len()
            || !done.iter().all(|b| *b == b'+')
            || moves.queues.iter().any(|(topic, id)| !component(topic) || *id < 0)
            || moves.indexes.iter().any(|name| !component(name) || !index_key(name))
        {
            return Err(corrupt());
        }
        Ok((moves, done.len()))
    }

    fn boundary(&self) -> Result<(), StoreError> {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering::Relaxed;
            if self.interrupt.fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1)) == Ok(1) {
                return Err(error::unavailable(OP));
            }
        }
        Ok(())
    }

    async fn move_queue(&self, topic: &str, id: i32) -> Result<(), StoreError> {
        let relative = format!("{topic}/{id}");
        let queue = self.data_root()?.join(&relative);
        let source = self.local.join(topic);
        exists(&source).await?;
        relocate(&self.local.join(&relative), &queue).await?;
        self.boundary()?;
        for (old, new) in [("commitlog", "COMMIT_LOG"), ("consumequeue", "CONSUME_QUEUE")] {
            let directory = queue.join(new);
            if exists(&queue.join(old)).await? {
                relocate(&queue.join(old), &directory).await?;
                self.boundary()?;
            }
            for file in entries(&directory, false).await? {
                if file.len() == 20 {
                    let offset: u64 = file.parse().map_err(|_| corrupt())?;
                    relocate(&directory.join(file), &directory.join(offset_name(offset))).await?;
                    self.boundary()?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn bind_prefix(&self, migrating: bool) -> Result<(), StoreError> {
        let prefix = if self.explicit.is_some() {
            self.namespace.clone()
        } else if migrating || exists(&self.local.join(&self.namespace)).await? {
            tracing::warn!("existing tiered layout detected, retaining the original storage root");
            self.namespace.clone()
        } else {
            format!("tiered/{}", self.namespace)
        };
        if *self.prefix.get_or_init(|| prefix.clone()) != prefix {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(crate) async fn prepare(&self, metadata: &JsonMetadataStore) -> Result<(), StoreError> {
        let old = self.local.join("config");
        let new = self.state_root().join("config");
        let journal = self.journal();
        exists(&old).await?;
        let resume = exists(&journal).await?;
        let (moves, done) = if resume {
            let (moves, done) = self.read_plan().await?;
            (Some(moves), done)
        } else if exists(&new.join(SNAPSHOT)).await? {
            (None, 0)
        } else {
            (self.discover().await?, 0)
        };
        self.bind_prefix(moves.is_some()).await?;
        let destination = self.data_root()?;
        if moves.as_ref().is_some_and(|m| m.destination != destination) {
            return Err(corrupt());
        }
        if !resume && moves.is_some() && exists(&destination).await? {
            return Err(corrupt());
        }
        let Some(moves) = moves else {
            ensure_dir(&new).await?;
            return Ok(());
        };
        if moves.metadata && exists(&old.join(SNAPSHOT)).await? {
            metadata.validate_legacy(&fs::read(old.join(SNAPSHOT)).await.map_err(io)?)?;
        }
        if !resume {
            self.write_plan(&moves).await?;
        }
        self.migrating.store(true, Ordering::Release);
        self.boundary()?;
        ensure_dir(&destination).await?;
        ensure_dir(&new).await?;
        let mut log = fs::OpenOptions::new().append(true).open(&journal).await.map_err(io)?;
        for (topic, id) in moves.queues.iter().skip(done) {
            self.move_queue(topic, *id).await?;
            log.write_all(b"+").await.map_err(io)?;
            log.sync_all().await.map_err(io)?;
            self.boundary()?;
        }
        for name in moves.indexes {
            relocate(
                &self.local.join("index").join(&name),
                &destination.join(INDEX).join(name),
            )
            .await?;
            self.boundary()?;
        }
        for (enabled, name) in [(moves.active, ACTIVE), (moves.metadata, SNAPSHOT)] {
            if enabled {
                relocate(&old.join(name), &new.join(name)).await?;
                self.boundary()?;
            }
        }
        Ok(())
    }

    pub(crate) async fn finish(&self) -> Result<(), StoreError> {
        if self.migrating.load(Ordering::Acquire) {
            self.boundary()?;
            fs::remove_file(self.journal()).await.map_err(io)?;
            sync_directory(&self.local.join("config")).await?;
            self.migrating.store(false, Ordering::Release);
        }
        Ok(())
    }
}
