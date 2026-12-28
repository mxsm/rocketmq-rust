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

use std::fs;
use std::ops::Deref;
use std::ops::DerefMut;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use cheetah_string::CheetahString;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockReadGuard;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::common::time_utils::time_millis_to_human_string;
use rocketmq_store_local::index::codec::IndexFlushPoint;
#[cfg(test)]
use rocketmq_store_local::index::service::build_index_key;
use rocketmq_store_local::index::service::build_index_key_into;
#[cfg(test)]
use rocketmq_store_local::index::service::build_index_key_with_type;
use rocketmq_store_local::index::service::destroy_index_files_with_outcome;
use rocketmq_store_local::index::service::drive_index_build_keys;
use rocketmq_store_local::index::service::drive_index_service_put;
use rocketmq_store_local::index::service::expired_index_file_count;
use rocketmq_store_local::index::service::has_indexable_keys;
use rocketmq_store_local::index::service::index_flush_checkpoint_timestamp;
use rocketmq_store_local::index::service::index_key_len;
use rocketmq_store_local::index::service::index_safe_offset;
use rocketmq_store_local::index::service::max_index_dispatch_offset;
use rocketmq_store_local::index::service::plan_index_build;
use rocketmq_store_local::index::service::plan_last_index_file;
use rocketmq_store_local::index::service::query_index_files;
use rocketmq_store_local::index::service::restore_index_safe_offset;
use rocketmq_store_local::index::service::retry_index_file_create;
use rocketmq_store_local::index::service::should_remove_unsafe_index_file;
use rocketmq_store_local::index::service::shutdown_index_files;
use rocketmq_store_local::index::service::total_index_file_size;
use rocketmq_store_local::index::service::IndexBuildKeyKind;
use rocketmq_store_local::index::service::IndexBuildPreflight;
use rocketmq_store_local::index::service::IndexServiceFile;
use rocketmq_store_local::index::service::IndexServiceRoot;
use rocketmq_store_local::index::service::MAX_TRY_INDEX_FILE_CREATE;
use rocketmq_store_local::mapped_file::MappedFileRemovalStatus;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::base::dispatch_request::DispatchRequest;
use crate::base::store_checkpoint::StoreCheckpoint;
use crate::config::message_store_config::MessageStoreConfig;
use crate::index::index_file::IndexFile;
use crate::index::query_offset_result::QueryOffsetResult;
use crate::runtime::StoreRuntimeScope;
use crate::store::running_flags::RunningFlags;
use crate::store_path_config_helper::get_store_path_index;

const INVALID_INDEX_SAFE_OFFSET: u64 = u64::MAX;

#[derive(Clone)]
pub struct IndexService {
    root: IndexServiceRoot<IndexServiceAdapter>,
}

#[derive(Clone)]
pub struct IndexServiceAdapter {
    runtime_scope: StoreRuntimeScope,
    hash_slot_num: u32,
    index_num: u32,
    store_path: String,
    index_file_list: Arc<RwLock<Vec<Arc<IndexFile>>>>,
    operation_closing: Arc<RwLock<bool>>,
    message_store_config: Arc<MessageStoreConfig>,
    store_checkpoint: Arc<StoreCheckpoint>,
    running_flags: Arc<RunningFlags>,
    safe_progress_failed: Arc<AtomicBool>,
    accepted_safe_offset: Arc<AtomicI64>,
    safe_frontier_initialized: Arc<AtomicBool>,
    safe_progress_lock: Arc<Mutex<()>>,
    /// A flushed point that waits for the CommitLog flush to reach its safe offset. The lock also
    /// keeps flush point calls apart.
    pending_flush_point: Arc<Mutex<Option<IndexFlushPoint>>>,
}

/// What one [`IndexServiceAdapter::flush_index_point`] call did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexFlushPointOutcome {
    /// The service is closing, or the index is off after a build failure.
    Unavailable,
    /// The newest file has no entries, or is full and flushed as a whole.
    NoActiveFile,
    /// Nothing was indexed since the last point.
    Unchanged,
    /// A file could not be flushed, so no point was taken.
    FlushFailed,
    /// The point is flushed and recorded in the checkpoint.
    Recorded(IndexFlushPoint),
    /// The point is flushed. It is recorded once the CommitLog is flushed up to its safe offset.
    Pending(IndexFlushPoint),
}

/// What the entries built under one hold of the progress lock share.
#[derive(Default)]
struct IndexBuildBatch {
    /// Buffer that each index key is rendered into.
    key: String,
    /// The file the previous entry went to, which stays the last one in the list: only builds
    /// append files, and expiration never removes the last.
    file: Option<Arc<IndexFile>>,
}

impl IndexService {
    pub fn new(
        runtime_scope: StoreRuntimeScope,
        message_store_config: Arc<MessageStoreConfig>,
        store_checkpoint: Arc<StoreCheckpoint>,
        running_flags: Arc<RunningFlags>,
    ) -> Self {
        Self {
            root: IndexServiceRoot::new(IndexServiceAdapter::new(
                runtime_scope,
                message_store_config,
                store_checkpoint,
                running_flags,
            )),
        }
    }
}

impl Deref for IndexService {
    type Target = IndexServiceAdapter;

    fn deref(&self) -> &Self::Target {
        self.root.adapter()
    }
}

impl DerefMut for IndexService {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.root.adapter_mut()
    }
}

impl IndexServiceAdapter {
    fn new(
        runtime_scope: StoreRuntimeScope,
        message_store_config: Arc<MessageStoreConfig>,
        store_checkpoint: Arc<StoreCheckpoint>,
        running_flags: Arc<RunningFlags>,
    ) -> Self {
        Self {
            runtime_scope,
            hash_slot_num: message_store_config.max_hash_slot_num,
            index_num: message_store_config.max_index_num,
            store_path: get_store_path_index(message_store_config.store_path_root_dir.as_str()),
            index_file_list: Arc::new(Default::default()),
            operation_closing: Arc::new(RwLock::new(false)),
            message_store_config,
            store_checkpoint,
            running_flags,
            safe_progress_failed: Arc::new(AtomicBool::new(false)),
            accepted_safe_offset: Arc::new(AtomicI64::new(0)),
            safe_frontier_initialized: Arc::new(AtomicBool::new(false)),
            safe_progress_lock: Arc::new(Mutex::new(())),
            pending_flush_point: Arc::new(Mutex::new(None)),
        }
    }

    pub fn shutdown(&self) {
        self.shutdown_with_callbacks(|| {}, || {});
    }

    pub fn load(&mut self, last_exit_ok: bool) -> bool {
        let Some(_operation) = self.try_enter_operation() else {
            return false;
        };
        let dir = Path::new(&self.store_path);
        let Ok(read_dir) = fs::read_dir(dir) else {
            return true;
        };

        let mut files: Vec<_> = read_dir.filter_map(Result::ok).map(|entry| entry.path()).collect();

        // Sort files in ascending order
        files.sort_by(|a, b| a.file_name().cmp(&b.file_name()));

        let checkpoint_timestamp = self.store_checkpoint.index_msg_timestamp() as i64;
        let restored_index_safe_offset = self.store_checkpoint.index_safe_phy_offset();
        // After an unclean exit the first file newer than the checkpoint timestamp is cut back to
        // its recorded flush point instead of being removed, unless the index is off.
        let mut flush_point = self
            .store_checkpoint
            .index_flush_point()
            .filter(|_| !last_exit_ok && restored_index_safe_offset != INVALID_INDEX_SAFE_OFFSET);
        let mut write_list = self.index_file_list.write();

        let mut removed_unsafe_index_file = false;
        let mut cut_back_safe_offset = None;
        for file in files {
            let Some(file_path) = file.to_str() else {
                warn!("Invalid file path: {:?}", file);
                continue;
            };

            let index_file =
                match IndexFile::try_new(file_path, self.hash_slot_num as usize, self.index_num as usize, 0, 0) {
                    Ok(index_file) => index_file,
                    Err(error) => {
                        error!("load index file {} failed: {}", file_path, error);
                        return false;
                    }
                };
            index_file.load();

            // The files after one that was cut back index messages it no longer covers.
            if cut_back_safe_offset.is_some()
                || should_remove_unsafe_index_file(last_exit_ok, index_file.get_end_timestamp(), checkpoint_timestamp)
            {
                if let Some(point) = flush_point.take() {
                    match index_file.cut_back_to(&point) {
                        Ok(cut) => {
                            info!(
                                file_path,
                                dropped_entries = cut.dropped_entries,
                                repaired_slots = cut.repair.slots,
                                reattached_slots = cut.repair.reattached,
                                entries_read = cut.repair.entries_read,
                                safe_offset = point.safe_offset,
                                "index file cut back to its flush point after an unclean exit"
                            );
                            cut_back_safe_offset = Some(point.safe_offset);
                            write_list.push(Arc::new(index_file));
                            continue;
                        }
                        Err(error) => {
                            warn!(file_path, %error, "index file kept no flush point; rebuilding it");
                        }
                    }
                }
                if !index_file.try_destroy(0).is_namespace_removed() {
                    error!(
                        file_path,
                        "unsafe index file cleanup deferred; aborting load so the path remains retryable"
                    );
                    return false;
                }
                removed_unsafe_index_file = true;
                continue;
            }

            info!("load index file OK, {}", file_path);
            write_list.push(Arc::new(index_file));
        }

        let loaded_index_safe_offset = restore_index_safe_offset(&write_list, 0, true);
        let effective_index_safe_offset = if restored_index_safe_offset == INVALID_INDEX_SAFE_OFFSET {
            // An earlier run stopped the index at a gap and kept no safe offset. The index takes
            // entries only in CommitLog order, so the retained files still cover a gap-free prefix.
            // Resume after it: dispatch then rebuilds the rest, and a gap that is still there stops
            // the index again.
            warn!(
                resume_offset = loaded_index_safe_offset,
                "message index was stopped by an earlier build failure; resuming from the end of the index files"
            );
            loaded_index_safe_offset
        } else {
            match cut_back_safe_offset {
                Some(safe_offset) => safe_offset.max(0) as u64,
                None => restore_index_safe_offset(&write_list, restored_index_safe_offset, removed_unsafe_index_file),
            }
        };
        self.store_checkpoint
            .set_index_safe_phy_offset(effective_index_safe_offset);
        self.accepted_safe_offset.store(
            effective_index_safe_offset.min(i64::MAX as u64) as i64,
            Ordering::Release,
        );
        info!(
            "index safe offset restored, persisted: {}, loaded: {}, effective: {}, removedUnsafeIndexFile: {}, \
             cutBackToFlushPoint: {}",
            restored_index_safe_offset,
            loaded_index_safe_offset,
            effective_index_safe_offset,
            removed_unsafe_index_file,
            cut_back_safe_offset.is_some()
        );

        true
    }

    #[inline]
    pub fn get_total_size(&self) -> u64 {
        let index_file_list = self.index_file_list.read();
        total_index_file_size(&index_file_list)
    }

    #[inline]
    pub fn get_max_dispatch_commit_log_offset(&self) -> Option<i64> {
        max_index_dispatch_offset(&self.index_file_list.read())
    }

    #[inline]
    pub fn index_safe_phy_offset(&self) -> u64 {
        let safe_offset = self.store_checkpoint.index_safe_phy_offset();
        if safe_offset == INVALID_INDEX_SAFE_OFFSET {
            0
        } else {
            safe_offset
        }
    }

    pub fn available_index_safe_phy_offset(&self) -> Option<u64> {
        (!self.safe_progress_failed.load(Ordering::Acquire)).then(|| self.index_safe_phy_offset())
    }

    /// Seeds the contiguous index frontier at the first retained CommitLog byte.
    pub fn initialize_dispatch_frontier(&self, commit_log_min_offset: i64) -> Option<i64> {
        let _guard = self.safe_progress_lock.lock();
        if self.safe_progress_failed.load(Ordering::Acquire) {
            return None;
        }
        let persisted = self.store_checkpoint.index_safe_phy_offset().min(i64::MAX as u64) as i64;
        let frontier = persisted.max(commit_log_min_offset.max(0));
        self.accepted_safe_offset.store(frontier, Ordering::Release);
        self.safe_frontier_initialized.store(true, Ordering::Release);
        Some(frontier)
    }

    /// Persists a scanner-verified CommitLog BLANK transition.
    ///
    /// A scan that started before the frontier also passes blanks that the index already covers.
    /// They change nothing.
    pub fn advance_safe_frontier_over_blank(&self, blank_start_offset: i64, next_file_offset: i64) -> bool {
        let _guard = self.safe_progress_lock.lock();
        if self.safe_progress_failed.load(Ordering::Acquire)
            || blank_start_offset < 0
            || next_file_offset <= blank_start_offset
        {
            return false;
        }
        if !self.safe_frontier_initialized.load(Ordering::Acquire) {
            let persisted = self.store_checkpoint.index_safe_phy_offset().min(i64::MAX as u64) as i64;
            self.accepted_safe_offset.store(persisted, Ordering::Release);
            self.safe_frontier_initialized.store(true, Ordering::Release);
        }
        let accepted_safe_offset = self.accepted_safe_offset.load(Ordering::Acquire);
        if next_file_offset <= accepted_safe_offset {
            return true;
        }
        if accepted_safe_offset != blank_start_offset {
            self.mark_index_safe_progress_failed();
            return false;
        }
        for index_file in self.index_file_list.read().iter() {
            index_file.flush();
        }
        self.store_checkpoint.set_index_safe_phy_offset(next_file_offset as u64);
        if let Err(error) = self.store_checkpoint.flush() {
            error!(%error, "failed to persist local index BLANK frontier");
            self.mark_index_safe_progress_failed();
            return false;
        }
        self.accepted_safe_offset.store(next_file_offset, Ordering::Release);
        true
    }

    #[inline]
    pub fn advance_index_safe_offset_to(&self, index_safe_offset: i64) {
        if index_safe_offset <= 0 || self.safe_progress_failed.load(Ordering::Acquire) {
            return;
        }
        self.store_checkpoint
            .advance_index_safe_phy_offset(index_safe_offset as u64);
        self.accepted_safe_offset.store(index_safe_offset, Ordering::Release);
    }

    #[inline]
    pub fn flush_index_safe_offset(&self) -> std::io::Result<()> {
        self.store_checkpoint.flush()
    }

    pub fn delete_expired_file(&self, offset: u64) {
        let files = {
            let index_file_list = self.index_file_list.read();
            let expired_count = expired_index_file_count(&index_file_list, offset);
            if expired_count == 0 {
                return;
            }
            index_file_list.iter().take(expired_count).cloned().collect::<Vec<_>>()
        };

        if !files.is_empty() {
            self.delete_expired_file_list(files);
        }
    }

    fn delete_expired_file_list(&self, files: Vec<Arc<IndexFile>>) {
        if files.is_empty() {
            return;
        }

        info!("Delete expired index files, count: {}", files.len());

        let mut destroyed_files = Vec::new();
        for file in files.iter() {
            let file_name = file.get_file_name();
            match file.try_destroy(3000) {
                MappedFileRemovalStatus::NamespaceRemoved => {
                    destroyed_files.push(file_name.clone());
                    info!(file_name = %file_name, "expired index-file namespace removal succeeded");
                }
                MappedFileRemovalStatus::CleanupPending { ref_count } => {
                    warn!(
                        file_name = %file_name,
                        ref_count,
                        "expired index-file cleanup deferred; retaining this and later identities"
                    );
                    break;
                }
                MappedFileRemovalStatus::DeleteFailed { kind, raw_os_error } => {
                    error!(
                        file_name = %file_name,
                        ?kind,
                        ?raw_os_error,
                        "expired index-file namespace removal failed; retaining this and later identities"
                    );
                    break;
                }
            }
        }

        if !destroyed_files.is_empty() {
            let mut index_file_list = self.index_file_list.write();
            index_file_list.retain(|f| !destroyed_files.contains(f.get_file_name()));
        }
    }

    #[inline]
    pub fn destroy(&self) {
        let _ = self.destroy_with_outcome();
    }

    #[must_use]
    pub fn destroy_with_outcome(&self) -> bool {
        let mut index_file_list = self.index_file_list.write();
        destroy_index_files_with_outcome(&mut index_file_list, |file| match file.try_destroy(3000) {
            MappedFileRemovalStatus::NamespaceRemoved => true,
            MappedFileRemovalStatus::CleanupPending { ref_count } => {
                warn!(
                    file_name = %file.get_file_name(),
                    ref_count,
                    "index-file cleanup deferred; retaining this and later identities"
                );
                false
            }
            MappedFileRemovalStatus::DeleteFailed { kind, raw_os_error } => {
                error!(
                    file_name = %file.get_file_name(),
                    ?kind,
                    ?raw_os_error,
                    "index-file namespace removal failed; retaining this and later identities"
                );
                false
            }
        })
    }

    pub fn query_offset(&self, topic: &str, key: &str, max_num: i32, begin: i64, end: i64) -> QueryOffsetResult {
        self.query_offset_with_type(topic, key, max_num, begin, end, None)
    }

    /// Query offset with index type support (matches Java overload)
    ///
    /// # Arguments
    /// * `index_type` - `Some("T")` ([`MessageConst::INDEX_TAG_TYPE`]) looks up a tag as `topic#T#key` and
    ///   `Some("U")` ([`MessageConst::INDEX_UNIQUE_TYPE`]) looks up a unique key as `topic#U#key`. Any other value,
    ///   including `None` and `Some("")`, looks up the ordinary `topic#key`.
    pub fn query_offset_with_type(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: i64,
        end: i64,
        index_type: Option<&str>,
    ) -> QueryOffsetResult {
        let max_num = max_num.max(0).min(self.message_store_config.max_msgs_num_batch as i32);
        if max_num == 0 {
            return QueryOffsetResult::new(Vec::new(), 0, 0);
        }

        let query_index_type = index_type.filter(|idx_type| {
            !idx_type.is_empty()
                && matches!(
                    *idx_type,
                    MessageConst::INDEX_TAG_TYPE | MessageConst::INDEX_UNIQUE_TYPE
                )
        });
        let mut query_key = String::with_capacity(index_key_len(topic, key, query_index_type));
        let query_key = build_index_key_into(&mut query_key, topic, key, query_index_type);
        query_index_files(&self.index_file_list.read(), query_key, max_num as usize, begin, end)
    }

    pub fn build_index(&self, dispatch_request: &DispatchRequest) {
        self.build_index_batch(std::slice::from_ref(dispatch_request));
    }

    /// Indexes `dispatch_requests` in order, with the same result as one [`Self::build_index`] call
    /// for each of them.
    ///
    /// The batch holds the progress lock while indexing its requests. Queries do
    /// not take this lock. `flush_index_point` may wait for the batch to finish
    /// before taking its snapshot, then releases the lock before flushing files.
    pub fn build_index_batch(&self, dispatch_requests: &[DispatchRequest]) {
        let _ = self.build_index_with(dispatch_requests, || {});
    }

    fn build_index_with<OnEntered>(&self, dispatch_requests: &[DispatchRequest], on_entered: OnEntered) -> bool
    where
        OnEntered: FnOnce(),
    {
        let Some(_operation) = self.try_enter_operation() else {
            return false;
        };
        on_entered();
        let _frontier_guard = self.safe_progress_lock.lock();
        let mut batch = IndexBuildBatch::default();
        for dispatch_request in dispatch_requests {
            self.build_index_admitted(dispatch_request, &mut batch);
        }
        true
    }

    /// Indexes one request. The caller holds the progress lock.
    fn build_index_admitted(&self, dispatch_request: &DispatchRequest, batch: &mut IndexBuildBatch) {
        if self.safe_progress_failed.load(Ordering::Acquire) || self.running_flags.is_index_file_error() {
            if !self.safe_progress_failed.load(Ordering::Acquire) {
                self.mark_index_safe_progress_failed();
            }
            return;
        }
        let request_safe_offset = index_safe_offset(dispatch_request.commit_log_offset, dispatch_request.msg_size);
        if self.safe_frontier_initialized.load(Ordering::Acquire) {
            let accepted_safe_offset = self.accepted_safe_offset.load(Ordering::Acquire);
            if let Some(request_safe_offset) = request_safe_offset {
                if request_safe_offset <= accepted_safe_offset {
                    return;
                }
                if dispatch_request.commit_log_offset != accepted_safe_offset {
                    self.mark_index_safe_progress_failed();
                    return;
                }
            }
        }
        let tran_type = MessageSysFlag::get_transaction_value(dispatch_request.sys_flag);
        let topic = dispatch_request.topic.as_str();
        let keys = dispatch_request.keys.as_str();
        let tags = dispatch_request
            .properties_map
            .as_ref()
            .and_then(|properties| properties.get(MessageConst::PROPERTY_TAGS))
            .filter(|tags| !tags.is_empty());
        let preflight = plan_index_build(
            tran_type == MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
            has_indexable_keys(
                dispatch_request.uniq_key.as_ref().map(CheetahString::as_str),
                keys,
                tags,
                MessageConst::KEY_SEPARATOR,
            ),
            dispatch_request.commit_log_offset,
            dispatch_request.msg_size,
            match &batch.file {
                Some(file) if file.has_entries() => Some(file.get_end_phy_offset()),
                _ => self.get_max_dispatch_commit_log_offset(),
            },
        );
        match preflight {
            IndexBuildPreflight::Build => {}
            IndexBuildPreflight::AdvanceSafeOffset(safe_offset) => {
                if let Some(safe_offset) = safe_offset {
                    self.advance_index_safe_offset_to(safe_offset);
                }
                return;
            }
            IndexBuildPreflight::SkipOldOffset => return,
        }

        let index_file = batch
            .file
            .take()
            .filter(|file| !file.is_write_full())
            .or_else(|| self.retry_get_and_create_index_file());
        match index_file {
            Some(index_file_inner) => {
                let end_phy_offset = index_file_inner.get_end_phy_offset();
                if dispatch_request.commit_log_offset < end_phy_offset {
                    batch.file = Some(index_file_inner);
                    return;
                }
                let mut index_file_new = Some(index_file_inner);
                let index_key = &mut batch.key;
                let key_outcome = drive_index_build_keys(
                    dispatch_request.uniq_key.as_ref().map(CheetahString::as_str),
                    keys,
                    tags,
                    MessageConst::KEY_SEPARATOR,
                    MessageConst::INDEX_UNIQUE_TYPE,
                    MessageConst::INDEX_TAG_TYPE,
                    |kind, key, index_type| {
                        let kind_name = match kind {
                            IndexBuildKeyKind::Unique => "uniq key",
                            IndexBuildKeyKind::Normal => "key",
                            IndexBuildKeyKind::Tag => "tags",
                        };
                        let Some(index_file) = index_file_new.take() else {
                            error!(
                                "skip index {} {} because no writable index file is available, commitlog {}",
                                kind_name, key, dispatch_request.commit_log_offset
                            );
                            return false;
                        };
                        index_file_new = self.put_key(
                            index_file,
                            dispatch_request,
                            build_index_key_into(index_key, topic, key, index_type),
                        );
                        if index_file_new.is_none() {
                            error!(
                                "putKey error commitlog {} {} {}",
                                dispatch_request.commit_log_offset, kind_name, key
                            );
                        }
                        index_file_new.is_some()
                    },
                );
                if key_outcome.advances_safe_offset() {
                    self.advance_index_safe_offset_for_request(dispatch_request);
                } else {
                    self.running_flags.make_index_file_error();
                    self.mark_index_safe_progress_failed();
                }
                batch.file = index_file_new;
            }
            None => {
                self.mark_index_safe_progress_failed();
                error!("build index error, stop building index");
            }
        }
    }

    fn advance_index_safe_offset_for_request(&self, dispatch_request: &DispatchRequest) {
        if let Some(safe_offset) = index_safe_offset(dispatch_request.commit_log_offset, dispatch_request.msg_size) {
            self.advance_index_safe_offset_to(safe_offset);
        }
    }

    fn mark_index_safe_progress_failed(&self) {
        self.safe_progress_failed.store(true, Ordering::Release);
        self.accepted_safe_offset.store(-1, Ordering::Release);
        self.store_checkpoint
            .set_index_safe_phy_offset(INVALID_INDEX_SAFE_OFFSET);
        if let Err(error) = self.store_checkpoint.flush() {
            error!(%error, "failed to persist invalid local index safe progress");
        }
    }

    #[inline]
    fn put_key(&self, index_file: Arc<IndexFile>, msg: &DispatchRequest, idx_key: &str) -> Option<Arc<IndexFile>> {
        drive_index_service_put(
            index_file,
            |index_file| index_file.put_key(idx_key, msg.commit_log_offset, msg.store_timestamp),
            |index_file| {
                warn!(
                    "Index file [{}] is full, trying to create another one",
                    index_file.get_file_name()
                );
                self.retry_get_and_create_index_file()
            },
        )
    }

    fn retry_get_and_create_index_file(&self) -> Option<Arc<IndexFile>> {
        let index_file = retry_index_file_create(
            MAX_TRY_INDEX_FILE_CREATE,
            || self.get_and_create_last_index_file_admitted(),
            |attempt, max_attempts| {
                warn!("Failed to create index file, attempt {attempt}/{max_attempts}");
                thread::sleep(Duration::from_secs(1));
            },
        );
        if index_file.is_none() {
            self.running_flags.make_index_file_error();
            error!(
                "Failed to create index file after {} attempts, marking error flag",
                MAX_TRY_INDEX_FILE_CREATE
            );
        }
        index_file
    }

    pub fn get_and_create_last_index_file(&self) -> Option<Arc<IndexFile>> {
        let _operation = self.try_enter_operation()?;
        self.get_and_create_last_index_file_admitted()
    }

    fn get_and_create_last_index_file_admitted(&self) -> Option<Arc<IndexFile>> {
        let seed = plan_last_index_file(&self.index_file_list.read());
        if let Some(index_file) = seed.reusable {
            return Some(index_file);
        }

        let file_name = format!(
            "{}{}{}",
            self.store_path,
            std::path::MAIN_SEPARATOR,
            time_millis_to_human_string(current_millis() as i64)
        );
        let new_index_file = match IndexFile::try_new(
            file_name.as_str(),
            self.hash_slot_num as usize,
            self.index_num as usize,
            seed.previous_end_phy_offset,
            seed.previous_end_timestamp,
        ) {
            Ok(index_file) => Arc::new(index_file),
            Err(error) => {
                error!("create index file {} failed: {}", file_name, error);
                self.running_flags.make_index_file_error();
                return None;
            }
        };
        self.index_file_list.write().push(new_index_file.clone());

        if let Some(previous_index_file) = seed.previous_full {
            let index_service = self.clone();
            let fallback_index_file = previous_index_file.clone();
            if let Err(error) =
                crate::runtime::spawn_background_io(&self.runtime_scope, "index-file-flush", move || {
                    index_service.flush(Some(previous_index_file));
                })
            {
                warn!("failed to spawn index file flush task, flushing inline: {error}");
                self.flush(Some(fallback_index_file));
            }
        }
        Some(new_index_file)
    }

    fn try_enter_operation(&self) -> Option<RwLockReadGuard<'_, bool>> {
        let operation = self.operation_closing.read();
        if *operation {
            return None;
        }
        Some(operation)
    }

    fn shutdown_with_callbacks<BeforeWait, OnClosing>(&self, before_wait: BeforeWait, on_closing: OnClosing)
    where
        BeforeWait: FnOnce(),
        OnClosing: FnOnce(),
    {
        before_wait();
        let mut closing = self.operation_closing.write();
        if *closing {
            return;
        }
        *closing = true;
        on_closing();

        let files = self.index_file_list.read().clone();
        shutdown_index_files(&files, |index_file| index_file.shutdown());
    }

    #[inline]
    pub fn flush(&self, index_file: Option<Arc<IndexFile>>) {
        let Some(index_file) = index_file else {
            return;
        };

        let index_msg_timestamp = index_flush_checkpoint_timestamp(index_file.as_ref());

        index_file.flush();

        if let Some(index_msg_timestamp) = index_msg_timestamp {
            self.store_checkpoint.advance_index_msg_timestamp(index_msg_timestamp);
            let _ = self.store_checkpoint.flush();
        }
    }

    /// Flushes the index files and records the flushed state of the newest one in the checkpoint,
    /// so that recovery after an unclean exit keeps it (see [`Self::load`]).
    ///
    /// The newest file's header and the index safe offset are taken together under the build
    /// lock, between two messages. Then every file that the checkpoint's index timestamp does not
    /// cover yet is flushed, oldest first. The point is recorded only once
    /// `commit_log_flushed_offset` reaches its safe offset, so that the index never claims messages
    /// a power loss could take from the CommitLog. Until then it stays pending and a later call
    /// records it.
    pub fn flush_index_point(&self, commit_log_flushed_offset: i64) -> IndexFlushPointOutcome {
        let Some(_operation) = self.try_enter_operation() else {
            return IndexFlushPointOutcome::Unavailable;
        };
        let mut pending = self.pending_flush_point.lock();
        if let Some(point) = (*pending).filter(|point| point.safe_offset <= commit_log_flushed_offset) {
            self.record_flush_point(point);
            *pending = None;
        }

        let (files, point) = {
            let _frontier_guard = self.safe_progress_lock.lock();
            let safe_offset = self.store_checkpoint.index_safe_phy_offset();
            if self.safe_progress_failed.load(Ordering::Acquire) || safe_offset == INVALID_INDEX_SAFE_OFFSET {
                return IndexFlushPointOutcome::Unavailable;
            }
            let files = self.index_file_list.read().clone();
            let point = files
                .last()
                .filter(|file| file.has_entries() && !file.is_write_full())
                .map(|file| IndexFlushPoint {
                    header: file.header_record(),
                    safe_offset: safe_offset.min(i64::MAX as u64) as i64,
                });
            (files, point)
        };
        let latest = (*pending).or_else(|| self.store_checkpoint.index_flush_point());
        if point.is_some() && point == latest {
            return match *pending {
                Some(point) => IndexFlushPointOutcome::Pending(point),
                None => IndexFlushPointOutcome::Unchanged,
            };
        }

        let Some((active, older)) = files.split_last() else {
            return IndexFlushPointOutcome::NoActiveFile;
        };
        for file in older.iter().chain([active]) {
            let point_file = point.is_some() && Arc::ptr_eq(file, active);
            if !point_file && file.get_end_timestamp() <= self.index_msg_timestamp() {
                continue;
            }
            if file.is_write_full() {
                self.flush(Some(Arc::clone(file)));
            } else if let Err(error) = file.try_flush() {
                warn!(file_name = %file.get_file_name(), %error, "periodic index file flush failed");
                return IndexFlushPointOutcome::FlushFailed;
            }
        }
        let Some(point) = point else {
            return IndexFlushPointOutcome::NoActiveFile;
        };
        // A full file whose flush failed is still newer than the index timestamp.
        let older_files_flushed = older
            .iter()
            .all(|file| file.get_end_timestamp() <= self.index_msg_timestamp());
        if !older_files_flushed {
            return IndexFlushPointOutcome::FlushFailed;
        }
        if point.safe_offset <= commit_log_flushed_offset {
            self.record_flush_point(point);
            *pending = None;
            IndexFlushPointOutcome::Recorded(point)
        } else {
            *pending = Some(point);
            IndexFlushPointOutcome::Pending(point)
        }
    }

    fn index_msg_timestamp(&self) -> i64 {
        self.store_checkpoint.index_msg_timestamp().min(i64::MAX as u64) as i64
    }

    fn record_flush_point(&self, point: IndexFlushPoint) {
        self.store_checkpoint.set_index_flush_point(point);
        if let Err(error) = self.store_checkpoint.flush() {
            warn!(%error, "failed to persist the index flush point");
        }
    }

    pub(crate) fn flush_release_checkpoint(&self) -> std::io::Result<i64> {
        let files = self.index_file_list.read().clone();
        for index_file in &files {
            index_file.flush();
        }
        if !self.safe_progress_failed.load(Ordering::Acquire) {
            let safe_offset = max_index_dispatch_offset(&files).unwrap_or_default().max(0);
            self.store_checkpoint.advance_index_safe_phy_offset(safe_offset as u64);
        }
        self.store_checkpoint.flush()?;
        Ok(self.index_safe_phy_offset().min(i64::MAX as u64) as i64)
    }
}

impl IndexServiceFile for IndexFile {
    fn file_size(&self) -> usize {
        IndexFile::get_file_size(self)
    }

    fn has_entries(&self) -> bool {
        IndexFile::has_entries(self)
    }

    fn is_write_full(&self) -> bool {
        IndexFile::is_write_full(self)
    }

    fn begin_timestamp(&self) -> i64 {
        IndexFile::get_begin_timestamp(self)
    }

    fn end_timestamp(&self) -> i64 {
        IndexFile::get_end_timestamp(self)
    }

    fn end_phy_offset(&self) -> i64 {
        IndexFile::get_end_phy_offset(self)
    }

    fn is_time_matched(&self, begin: i64, end: i64) -> bool {
        IndexFile::is_time_matched(self, begin, end)
    }

    fn select_phy_offsets(&self, offsets: &mut Vec<i64>, key: &str, max_num: usize, begin: i64, end: i64) {
        IndexFile::select_phy_offset(self, offsets, key, max_num, begin, end);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    use tempfile::tempdir;

    use rocketmq_model::message::Properties;

    use super::*;
    use crate::config::message_store_config::MessageStoreConfig;
    use crate::store::running_flags::RunningFlags;

    fn new_index_service_for_test(temp_dir: &tempfile::TempDir, checkpoint_name: &str) -> IndexService {
        new_index_service_for_test_with_limits(temp_dir, checkpoint_name, 64)
    }

    fn new_index_service_for_test_with_limits(
        temp_dir: &tempfile::TempDir,
        checkpoint_name: &str,
        max_index_num: u32,
    ) -> IndexService {
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir),
            max_hash_slot_num: 32,
            max_index_num,
            ..MessageStoreConfig::default()
        });
        let temp_file = temp_dir.path().join(checkpoint_name);
        let store_checkpoint = Arc::new(StoreCheckpoint::new(&temp_file).unwrap());
        let running_flags = Arc::new(RunningFlags::default());

        IndexService::new(
            crate::runtime::test_scope("index-service-test"),
            message_store_config,
            store_checkpoint,
            running_flags,
        )
    }

    #[test]
    fn test_build_key_formats() {
        // Test default key format: topic#key
        let key1 = build_index_key("TestTopic", "key123");
        assert_eq!(key1, "TestTopic#key123");

        // Test key with type format: topic#indexType#key
        let key2 = build_index_key_with_type("TestTopic", "tagValue", MessageConst::INDEX_TAG_TYPE);
        assert_eq!(key2, "TestTopic#T#tagValue");
    }

    #[test]
    fn test_build_index_with_tags() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir.clone()),
            ..MessageStoreConfig::default()
        });
        let temp_file = temp_dir.path().join("store_checkpoint_test_build_index_with_tags");
        let store_checkpoint = Arc::new(StoreCheckpoint::new(&temp_file).unwrap());
        let running_flags = Arc::new(RunningFlags::default());

        let index_service = IndexService::new(
            crate::runtime::test_scope("index-tags-test"),
            message_store_config,
            store_checkpoint,
            running_flags,
        );

        // Create dispatch request with tags in properties_map
        let mut properties = HashMap::new();
        properties.insert(
            CheetahString::from_static_str(MessageConst::PROPERTY_TAGS),
            CheetahString::from_slice("TestTag"),
        );

        let dispatch_request = DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            queue_id: 0,
            commit_log_offset: 1000,
            msg_size: 100,
            body_size: 0,
            tags_code: 0,
            store_timestamp: 1000000000000,
            consume_queue_offset: 0,
            keys: CheetahString::from_string(format!("key1{}key2", MessageConst::KEY_SEPARATOR)),
            success: true,
            uniq_key: Some(CheetahString::from_slice("uniq123")),
            sys_flag: 0,
            prepared_transaction_offset: 0,
            properties_map: Some(Properties::try_from_map(&properties).unwrap()),
            bit_map: None,
            buffer_size: -1,
            msg_base_offset: -1,
            batch_size: 1,
            next_reput_from_offset: -1,
            offset_id: None,
        };

        index_service.build_index(&dispatch_request);

        for key in ["key1", "key2"] {
            let result = index_service.query_offset("TestTopic", key, 10, 0, i64::MAX);
            assert_eq!(result.get_phy_offsets(), &[1000], "missing index for key {key}");
        }

        let unique_result = index_service.query_offset_with_type(
            "TestTopic",
            "uniq123",
            10,
            0,
            i64::MAX,
            Some(MessageConst::INDEX_UNIQUE_TYPE),
        );
        assert_eq!(unique_result.get_phy_offsets(), &[1000]);

        let tag_result = index_service.query_offset_with_type(
            "TestTopic",
            "TestTag",
            10,
            0,
            i64::MAX,
            Some(MessageConst::INDEX_TAG_TYPE),
        );
        assert_eq!(tag_result.get_phy_offsets(), &[1000]);
    }

    #[test]
    fn query_offset_with_unknown_index_type_falls_back_to_ordinary_key() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_unknown_index_type");

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });

        let query = |index_type| {
            index_service
                .query_offset_with_type("TestTopic", "key1", 10, 0, i64::MAX, index_type)
                .get_phy_offsets()
                .clone()
        };
        assert_eq!(query(None), vec![1000]);
        assert_eq!(query(Some("X")), vec![1000]);
        assert_eq!(query(Some("")), vec![1000]);
        assert!(query(Some(MessageConst::INDEX_TAG_TYPE)).is_empty());
        assert!(query(Some(MessageConst::INDEX_UNIQUE_TYPE)).is_empty());
    }

    #[test]
    fn build_index_skips_message_without_indexable_keys() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_empty_index_skip");

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            ..DispatchRequest::default()
        });

        assert_eq!(index_service.get_total_size(), 0);
        assert_eq!(index_service.index_safe_phy_offset(), 1100);
    }

    #[test]
    fn build_index_skips_rollback_without_creating_index_file() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_rollback_index_skip");

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            uniq_key: Some(CheetahString::from_slice("uniq123")),
            sys_flag: MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
            ..DispatchRequest::default()
        });

        assert_eq!(index_service.get_total_size(), 0);
        assert_eq!(index_service.index_safe_phy_offset(), 1100);
    }

    #[test]
    fn build_index_advances_index_safe_offset_after_indexed_message() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_index_safe_advance");

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });

        assert_eq!(index_service.index_safe_phy_offset(), 1100);
    }

    #[test]
    fn failed_index_progress_prevents_a_later_success_from_leaping_the_safe_offset() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_index_failure_latch");
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("first-key"),
            ..DispatchRequest::default()
        });
        assert_eq!(index_service.index_safe_phy_offset(), 1100);

        index_service.running_flags.make_index_file_error();
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 2000,
            msg_size: 100,
            store_timestamp: 1000000001000,
            keys: CheetahString::from_slice("failed-key"),
            ..DispatchRequest::default()
        });
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 3000,
            msg_size: 100,
            store_timestamp: 1000000002000,
            keys: CheetahString::from_slice("later-key"),
            ..DispatchRequest::default()
        });

        assert_eq!(index_service.index_safe_phy_offset(), 0);
        assert!(
            index_service
                .query_offset("TestTopic", "later-key", 10, 0, i64::MAX)
                .get_phy_offsets()
                .is_empty(),
            "the failure latch must stop later index writes as well as safe-watermark advancement"
        );
        index_service.shutdown();
        drop(index_service);

        let mut restarted = new_index_service_for_test(&temp_dir, "store_checkpoint_test_index_failure_latch");
        assert!(restarted.load(true));
        // The restart resumes after the last indexed entry, as recovery does, so a request past
        // the gap still stops the index.
        assert_eq!(restarted.initialize_dispatch_frontier(0), Some(1000));
        restarted.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 4000,
            msg_size: 100,
            store_timestamp: 1000000003000,
            keys: CheetahString::from_slice("restart-later-key"),
            ..DispatchRequest::default()
        });
        assert_eq!(restarted.index_safe_phy_offset(), 0);
        assert!(restarted
            .query_offset("TestTopic", "restart-later-key", 10, 0, i64::MAX)
            .get_phy_offsets()
            .is_empty());
    }

    #[test]
    fn a_restart_rebuilds_an_index_that_an_earlier_failure_stopped() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_index_failure_resume";
        let request = |offset: i64, key: &str| DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: offset,
            msg_size: 100,
            store_timestamp: 1000000000000 + offset,
            keys: CheetahString::from_slice(key),
            ..DispatchRequest::default()
        };
        let index_service = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        index_service.build_index(&request(1000, "first-key"));
        // A gap stops the index and persists the invalid safe offset, as #14511 did.
        index_service.build_index(&request(1200, "after-gap-key"));
        assert_eq!(index_service.available_index_safe_phy_offset(), None);
        assert_eq!(
            index_service.store_checkpoint.index_safe_phy_offset(),
            INVALID_INDEX_SAFE_OFFSET
        );
        index_service.shutdown();
        drop(index_service);

        let mut restarted = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert!(restarted.load(true));
        assert_eq!(restarted.initialize_dispatch_frontier(0), Some(1000));
        // Recovery dispatches again from the frontier; nothing is missing this time.
        for (offset, key) in [(1000, "first-key"), (1100, "second-key"), (1200, "after-gap-key")] {
            restarted.build_index(&request(offset, key));
        }
        assert_eq!(restarted.available_index_safe_phy_offset(), Some(1300));
        for key in ["second-key", "after-gap-key"] {
            assert!(
                !restarted
                    .query_offset("TestTopic", key, 10, 0, i64::MAX)
                    .get_phy_offsets()
                    .is_empty(),
                "{key} must be indexed after the restart"
            );
        }
        restarted.shutdown();
        drop(restarted);

        let mut reopened = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert!(reopened.load(true));
        // A clean reload starts at the last indexed entry, as it always does.
        assert_eq!(reopened.available_index_safe_phy_offset(), Some(1200));
    }

    #[test]
    fn ordinary_dispatch_gap_is_not_mistaken_for_commitlog_blank_padding() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_index_unverified_gap";
        let index_service = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 80,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("tail-key"),
            ..DispatchRequest::default()
        });
        assert_eq!(index_service.index_safe_phy_offset(), 1080);

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1100,
            msg_size: 50,
            store_timestamp: 1000000001000,
            keys: CheetahString::from_slice("after-unverified-gap"),
            ..DispatchRequest::default()
        });
        assert_eq!(index_service.index_safe_phy_offset(), 0);
        assert!(index_service
            .query_offset("TestTopic", "after-unverified-gap", 10, 0, i64::MAX)
            .get_phy_offsets()
            .is_empty());
        index_service.shutdown();

        // A restart resumes after the last indexed entry, so dispatch can fill the gap.
        let mut restarted = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert!(restarted.load(true));
        assert_eq!(restarted.available_index_safe_phy_offset(), Some(1000));
    }

    /// Contiguous requests that mix unique, normal and tag keys with messages that have none and
    /// with rolled back transactions.
    fn mixed_requests(count: i64) -> Vec<DispatchRequest> {
        (0..count)
            .map(|index| {
                let mut request = DispatchRequest {
                    topic: CheetahString::from_string(format!("Topic{}", index % 3)),
                    commit_log_offset: 1000 + index * 100,
                    msg_size: 100,
                    store_timestamp: 1_000_000_000_000 + index * 1000,
                    ..DispatchRequest::default()
                };
                match index % 6 {
                    0 => request.keys = CheetahString::from_string(format!("order-{index}  shared-key")),
                    1 => request.uniq_key = Some(CheetahString::from_string(format!("uniq-{index}"))),
                    2 => {}
                    3 => {
                        request.keys = CheetahString::from_string(format!("rollback-{index}"));
                        request.sys_flag = MessageSysFlag::TRANSACTION_ROLLBACK_TYPE;
                    }
                    4 => {
                        let tags = HashMap::from([(
                            CheetahString::from_static_str(MessageConst::PROPERTY_TAGS),
                            CheetahString::from_static_str("TagA"),
                        )]);
                        request.properties_map = Some(Properties::try_from_map(&tags).unwrap());
                    }
                    _ => {
                        request.uniq_key = Some(CheetahString::from_string(format!("uniq-{index}")));
                        request.keys = CheetahString::from_string(format!("order-{index}"));
                    }
                }
                request
            })
            .collect()
    }

    /// Index file contents in list order, and the safe offset.
    fn index_state(index_service: &IndexService) -> (Vec<Vec<u8>>, Option<u64>) {
        let files = index_service.index_file_list.read().clone();
        let contents = files
            .iter()
            .map(|file| {
                file.flush();
                fs::read(file.get_file_name().as_str()).expect("read index file")
            })
            .collect();
        (contents, index_service.available_index_safe_phy_offset())
    }

    /// Builds the same batches request by request and batch by batch. Returns the common state.
    fn assert_batches_match_single_builds(
        batches: &[Vec<DispatchRequest>],
        before_batch: impl Fn(&IndexService, usize),
    ) -> (Vec<Vec<u8>>, Option<u64>) {
        let states = [false, true].map(|batched| {
            let temp_dir = tempdir().unwrap();
            let index_service = new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_batch", 20);
            assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
            for (index, batch) in batches.iter().enumerate() {
                // An index file is named by the millisecond it is created in, and a batch creates at
                // most one.
                thread::sleep(Duration::from_millis(2));
                before_batch(&index_service, index);
                if batched {
                    index_service.build_index_batch(batch);
                } else {
                    batch.iter().for_each(|request| index_service.build_index(request));
                }
            }
            index_state(&index_service)
        });
        let [single, batched] = states;
        assert_eq!(batched.1, single.1);
        assert_eq!(batched.0.len(), single.0.len());
        assert!(batched.0 == single.0, "index file contents differ");
        single
    }

    /// Builds `chunks` one after another, a few milliseconds apart: index files are named by the
    /// millisecond they are created in.
    fn build_chunks(index_service: &IndexService, chunks: &[&[DispatchRequest]]) {
        for chunk in chunks {
            thread::sleep(Duration::from_millis(2));
            index_service.build_index_batch(chunk);
        }
    }

    /// The index files and safe offset of a service that indexed `requests` without a crash.
    fn uncrashed_index_state(requests: &[DispatchRequest], max_index_num: u32) -> (Vec<Vec<u8>>, Option<u64>) {
        let temp_dir = tempdir().unwrap();
        let index_service =
            new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_uncrashed", max_index_num);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        let chunks: Vec<_> = requests.chunks(8).collect();
        build_chunks(&index_service, &chunks);
        index_state(&index_service)
    }

    /// Drops `index_service` without shutting it down, as a crash does, and loads its files again
    /// after an unclean exit.
    fn restart_after_crash(
        index_service: IndexService,
        temp_dir: &tempfile::TempDir,
        checkpoint_name: &str,
        max_index_num: u32,
    ) -> IndexService {
        drop(index_service);
        let mut restarted = new_index_service_for_test_with_limits(temp_dir, checkpoint_name, max_index_num);
        assert!(restarted.load(false));
        restarted
    }

    fn found_offsets(index_service: &IndexService, request: &DispatchRequest) -> Vec<i64> {
        let topic = request.topic.as_str();
        let mut offsets = Vec::new();
        if let Some(uniq_key) = &request.uniq_key {
            offsets.extend(
                index_service
                    .query_offset_with_type(
                        topic,
                        uniq_key.as_str(),
                        64,
                        0,
                        i64::MAX,
                        Some(MessageConst::INDEX_UNIQUE_TYPE),
                    )
                    .get_phy_offsets()
                    .clone(),
            );
        }
        for key in request
            .keys
            .as_str()
            .split(MessageConst::KEY_SEPARATOR)
            .filter(|key| !key.is_empty())
        {
            offsets.extend(
                index_service
                    .query_offset(topic, key, 64, 0, i64::MAX)
                    .get_phy_offsets()
                    .clone(),
            );
        }
        offsets
    }

    fn is_found(index_service: &IndexService, request: &DispatchRequest) -> bool {
        found_offsets(index_service, request).contains(&request.commit_log_offset)
    }

    fn has_key(request: &DispatchRequest) -> bool {
        request.sys_flag != MessageSysFlag::TRANSACTION_ROLLBACK_TYPE
            && (request.uniq_key.is_some() || !request.keys.is_empty())
    }

    #[test]
    fn crash_between_flushes_keeps_the_flushed_entries_and_rebuilds_the_rest() {
        let requests = mixed_requests(40);
        let reference = uncrashed_index_state(&requests, 64);
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_crash_between_flushes";
        let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        build_chunks(&index_service, &[&requests[..8], &requests[8..20]]);
        let IndexFlushPointOutcome::Recorded(point) = index_service.flush_index_point(i64::MAX) else {
            panic!("the flush point is recorded");
        };
        assert_eq!(point.safe_offset, 1000 + 20 * 100);
        build_chunks(&index_service, &[&requests[20..32]]);

        let restarted = restart_after_crash(index_service, &temp_dir, checkpoint_name, 64);

        assert_eq!(restarted.index_file_list.read().len(), 1, "the file is kept");
        assert_eq!(restarted.available_index_safe_phy_offset(), Some(3000));
        assert_eq!(restarted.index_file_list.read()[0].header_record(), point.header);
        for request in requests.iter().filter(|request| has_key(request)) {
            assert_eq!(
                is_found(&restarted, request),
                request.commit_log_offset < 3000,
                "message at {}",
                request.commit_log_offset
            );
        }

        // Recovery dispatches from before the flush point; the index takes what it does not cover.
        assert_eq!(restarted.initialize_dispatch_frontier(1000), Some(3000));
        build_chunks(&restarted, &[&requests[..24], &requests[24..]]);
        for request in requests.iter().filter(|request| has_key(request)) {
            let keys = request
                .keys
                .as_str()
                .split(MessageConst::KEY_SEPARATOR)
                .filter(|key| !key.is_empty());
            let found = found_offsets(&restarted, request);
            assert_eq!(
                found
                    .iter()
                    .filter(|offset| **offset == request.commit_log_offset)
                    .count(),
                keys.count() + usize::from(request.uniq_key.is_some()),
                "each key of the message at {} is indexed once",
                request.commit_log_offset
            );
        }
        assert!(
            index_state(&restarted) == reference,
            "the index equals the one built without a crash"
        );
    }

    #[test]
    fn crash_right_after_a_flush_rebuilds_nothing() {
        let requests = mixed_requests(40);
        let reference = uncrashed_index_state(&requests, 64);
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_crash_after_flush";
        let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        build_chunks(&index_service, &[&requests[..20], &requests[20..]]);
        assert!(matches!(
            index_service.flush_index_point(i64::MAX),
            IndexFlushPointOutcome::Recorded(_)
        ));
        assert_eq!(
            index_service.flush_index_point(i64::MAX),
            IndexFlushPointOutcome::Unchanged
        );

        let restarted = restart_after_crash(index_service, &temp_dir, checkpoint_name, 64);

        assert!(index_state(&restarted) == reference);
        assert_eq!(restarted.initialize_dispatch_frontier(1000), Some(1000 + 40 * 100));
        build_chunks(&restarted, &[&requests]);
        assert!(index_state(&restarted) == reference, "nothing is indexed twice");
        assert!(requests
            .iter()
            .filter(|request| has_key(request))
            .all(|request| is_found(&restarted, request)));
    }

    #[test]
    fn crash_keeps_a_full_file_and_cuts_back_the_next_one() {
        let requests = mixed_requests(48);
        let reference = uncrashed_index_state(&requests, 20);
        assert_eq!(reference.0.len(), 3);
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_crash_after_roll";
        let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 20);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        let chunks: Vec<_> = requests[..24].chunks(8).collect();
        build_chunks(&index_service, &chunks);
        let IndexFlushPointOutcome::Recorded(point) = index_service.flush_index_point(i64::MAX) else {
            panic!("the flush point is recorded");
        };
        assert_eq!(point.safe_offset, 1000 + 24 * 100);
        let first = index_service.index_file_list.read()[0].clone();
        assert!(first.is_write_full());
        assert_eq!(
            index_service.store_checkpoint.index_msg_timestamp() as i64,
            first.get_end_timestamp(),
            "the full file is flushed before the point is recorded"
        );
        build_chunks(&index_service, &[&requests[24..32]]);
        assert_eq!(index_service.index_file_list.read().len(), 2);
        assert!(!index_service.index_file_list.read()[1].is_write_full());
        drop(first);

        let restarted = restart_after_crash(index_service, &temp_dir, checkpoint_name, 20);

        assert_eq!(restarted.index_file_list.read().len(), 2);
        assert_eq!(restarted.index_file_list.read()[1].header_record(), point.header);
        assert_eq!(
            restarted.available_index_safe_phy_offset(),
            Some(point.safe_offset as u64)
        );
        assert_eq!(restarted.initialize_dispatch_frontier(1000), Some(point.safe_offset));
        let chunks: Vec<_> = requests.chunks(8).collect();
        build_chunks(&restarted, &chunks);
        assert!(index_state(&restarted) == reference);
    }

    #[test]
    fn crash_with_lost_entries_after_the_flush_point_still_keeps_every_flushed_entry() {
        let requests = mixed_requests(60);
        let reference = uncrashed_index_state(&requests, 64);
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_power_loss";
        let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        build_chunks(&index_service, &[&requests[..30]]);
        let IndexFlushPointOutcome::Recorded(point) = index_service.flush_index_point(i64::MAX) else {
            panic!("the flush point is recorded");
        };
        build_chunks(&index_service, &[&requests[30..]]);
        let file = index_service.index_file_list.read()[0].clone();
        let file_name = file.get_file_name().to_string();
        let crashed = file.header_record();
        file.flush();
        drop(file);
        drop(index_service);

        // A power loss kept the header and the slots written after the flush point, but not the
        // entries the slots point at.
        let mut bytes = fs::read(&file_name).unwrap();
        let entries_start = 40 + 32 * 4;
        let dropped =
            entries_start + point.header.index_count as usize * 20..entries_start + crashed.index_count as usize * 20;
        let slots_after_flush = bytes[40..entries_start]
            .chunks_exact(4)
            .filter(|slot| i32::from_be_bytes([slot[0], slot[1], slot[2], slot[3]]) >= point.header.index_count)
            .count();
        assert!(
            slots_after_flush > 0,
            "some slots point at entries after the flush point"
        );
        bytes[dropped].fill(0);
        fs::write(&file_name, bytes).unwrap();

        let mut restarted = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert!(restarted.load(false));
        for request in requests[..30].iter().filter(|request| has_key(request)) {
            assert!(
                is_found(&restarted, request),
                "message at {}",
                request.commit_log_offset
            );
        }
        assert_eq!(restarted.initialize_dispatch_frontier(1000), Some(point.safe_offset));
        build_chunks(&restarted, &[&requests]);
        assert!(index_state(&restarted) == reference);
    }

    #[test]
    fn a_flush_point_waits_until_the_commitlog_is_flushed_past_it() {
        let requests = mixed_requests(20);
        let temp_dir = tempdir().unwrap();
        let index_service =
            new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_pending_point", 64);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        build_chunks(&index_service, &[&requests]);

        let IndexFlushPointOutcome::Pending(point) = index_service.flush_index_point(2999) else {
            panic!("the CommitLog is not flushed far enough");
        };
        assert_eq!(point.safe_offset, 3000);
        assert_eq!(index_service.store_checkpoint.index_flush_point(), None);
        assert_eq!(
            index_service.flush_index_point(2999),
            IndexFlushPointOutcome::Pending(point)
        );

        assert_eq!(index_service.flush_index_point(3000), IndexFlushPointOutcome::Unchanged);
        assert_eq!(index_service.store_checkpoint.index_flush_point(), Some(point));
        let reloaded = StoreCheckpoint::new(temp_dir.path().join("store_checkpoint_test_pending_point")).unwrap();
        assert_eq!(reloaded.index_flush_point(), Some(point));
    }

    #[test]
    fn crash_without_a_usable_flush_point_rebuilds_the_file() {
        let requests = mixed_requests(20);
        for case in ["no point", "point of another file", "index turned off"] {
            let temp_dir = tempdir().unwrap();
            let checkpoint_name = "store_checkpoint_test_unusable_point";
            let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
            assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
            build_chunks(&index_service, &[&requests]);
            match case {
                "no point" => {}
                "point of another file" => {
                    let IndexFlushPointOutcome::Recorded(mut point) = index_service.flush_index_point(i64::MAX) else {
                        panic!("the flush point is recorded");
                    };
                    point.header.begin_phy_offset += 1;
                    index_service.store_checkpoint.set_index_flush_point(point);
                }
                _ => {
                    assert!(matches!(
                        index_service.flush_index_point(i64::MAX),
                        IndexFlushPointOutcome::Recorded(_)
                    ));
                    index_service.mark_index_safe_progress_failed();
                }
            }
            index_service.store_checkpoint.flush().unwrap();

            let restarted = restart_after_crash(index_service, &temp_dir, checkpoint_name, 64);

            assert!(
                restarted.index_file_list.read().is_empty(),
                "{case}: the file is removed"
            );
            // An index that an earlier failure turned off is rebuilt as well.
            assert_eq!(restarted.available_index_safe_phy_offset(), Some(0), "{case}");
        }
    }

    #[test]
    fn a_clean_restart_ignores_the_flush_point() {
        let requests = mixed_requests(40);
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_clean_restart_point";
        let index_service = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert_eq!(index_service.initialize_dispatch_frontier(1000), Some(1000));
        build_chunks(&index_service, &[&requests[..20]]);
        assert!(matches!(
            index_service.flush_index_point(i64::MAX),
            IndexFlushPointOutcome::Recorded(_)
        ));
        build_chunks(&index_service, &[&requests[20..]]);
        let IndexFlushPointOutcome::Recorded(last) = index_service.flush_index_point(i64::MAX) else {
            panic!("the final flush point is recorded");
        };
        index_service.shutdown();
        drop(index_service);

        let mut restarted = new_index_service_for_test_with_limits(&temp_dir, checkpoint_name, 64);
        assert!(restarted.load(true));
        assert_eq!(restarted.index_file_list.read()[0].header_record(), last.header);
        assert!(requests
            .iter()
            .filter(|request| has_key(request))
            .all(|request| is_found(&restarted, request)));
    }

    #[test]
    fn a_batch_writes_the_same_files_as_single_builds() {
        let requests = mixed_requests(48);
        let batches: Vec<_> = requests.chunks(16).map(<[_]>::to_vec).collect();

        let (files, safe_offset) = assert_batches_match_single_builds(&batches, |_, _| {});

        assert!(files.len() > 1, "a batch crosses into the next index file");
        assert_eq!(safe_offset, Some(1000 + 48 * 100));
    }

    #[test]
    fn a_batch_skips_offsets_that_were_already_indexed() {
        let requests = mixed_requests(24);
        let batches = [requests[..12].to_vec(), requests[6..].to_vec()];

        let (_, safe_offset) = assert_batches_match_single_builds(&batches, |_, _| {});

        assert_eq!(safe_offset, Some(1000 + 24 * 100));
    }

    #[test]
    fn a_batch_continues_after_a_commitlog_blank() {
        let first = mixed_requests(6);
        let mut second = mixed_requests(12);
        second.iter_mut().for_each(|request| request.commit_log_offset += 1000);

        let (_, safe_offset) = assert_batches_match_single_builds(&[first, second], |index_service, batch| {
            if batch == 1 {
                assert!(index_service.advance_safe_frontier_over_blank(1600, 2000));
            }
        });

        assert_eq!(safe_offset, Some(2000 + 12 * 100));
    }

    #[test]
    fn a_covered_commitlog_blank_keeps_the_frontier() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_blank", 20);
        assert_eq!(index_service.initialize_dispatch_frontier(2400), Some(2400));

        assert!(index_service.advance_safe_frontier_over_blank(1600, 2000));
        assert!(index_service.advance_safe_frontier_over_blank(2300, 2400));
        assert_eq!(index_service.accepted_safe_offset.load(Ordering::Acquire), 2400);

        // The messages between the frontier and this blank were never indexed.
        assert!(!index_service.advance_safe_frontier_over_blank(2800, 3000));
        assert_eq!(index_service.accepted_safe_offset.load(Ordering::Acquire), -1);
    }

    #[test]
    fn a_batch_stops_at_the_request_that_single_builds_stop_at() {
        let mut requests = mixed_requests(16);
        // An unverified gap inside the batch fails the request after it.
        requests[8..]
            .iter_mut()
            .for_each(|request| request.commit_log_offset += 50);

        let (files, safe_offset) = assert_batches_match_single_builds(&[requests], |_, _| {});

        assert_eq!(files.len(), 1, "the requests before the gap are indexed");
        assert_eq!(safe_offset, None);
    }

    #[test]
    fn a_batch_stops_when_the_next_index_file_cannot_be_created() {
        let states = [false, true].map(|batched| {
            let temp_dir = tempdir().unwrap();
            let index_service = new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_create", 4);
            let request = |index: i64| DispatchRequest {
                topic: CheetahString::from_static_str("TestTopic"),
                commit_log_offset: 1000 + index * 100,
                msg_size: 100,
                store_timestamp: 1_000_000_000_000,
                keys: CheetahString::from_string(format!("key-{index}")),
                ..DispatchRequest::default()
            };
            index_service.build_index(&request(0));
            // The next file's parent is a regular file, so every attempt to create it fails.
            let mut adapter = index_service.root.adapter().clone();
            let blocker = temp_dir.path().join("not-a-directory");
            fs::write(&blocker, b"").unwrap();
            adapter.store_path = blocker.to_string_lossy().into_owned();
            let failing = IndexService {
                root: IndexServiceRoot::new(adapter),
            };
            let requests: Vec<_> = (1..6).map(request).collect();
            if batched {
                failing.build_index_batch(&requests);
            } else {
                requests.iter().for_each(|request| failing.build_index(request));
            }
            assert!(failing.running_flags.is_index_file_error());
            index_state(&failing)
        });

        assert_eq!(states[0].1, None);
        assert_eq!(states[0].0.len(), 1);
        assert!(states[0] == states[1], "a batch leaves the state of single builds");
    }

    #[test]
    fn shutdown_waits_for_entered_build_and_rejects_late_build_and_create() {
        let temp_dir = tempdir().unwrap();
        let index_service = Arc::new(new_index_service_for_test(
            &temp_dir,
            "store_checkpoint_test_shutdown_build_fence",
        ));
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let build_service = Arc::clone(&index_service);
        let build_entered = Arc::clone(&entered);
        let build_release = Arc::clone(&release);
        let build = thread::spawn(move || {
            build_service.build_index_with(
                &[DispatchRequest {
                    topic: CheetahString::from_slice("TestTopic"),
                    commit_log_offset: 1000,
                    msg_size: 100,
                    store_timestamp: 1_000_000_000_000,
                    keys: CheetahString::from_slice("entered-key"),
                    ..DispatchRequest::default()
                }],
                || {
                    build_entered.wait();
                    build_release.wait();
                },
            )
        });
        entered.wait();

        let (waiting_tx, waiting_rx) = mpsc::channel();
        let (closing_tx, closing_rx) = mpsc::channel();
        let shutdown_service = Arc::clone(&index_service);
        let shutdown = thread::spawn(move || {
            shutdown_service.shutdown_with_callbacks(
                || waiting_tx.send(()).expect("publish shutdown wait"),
                || closing_tx.send(()).expect("publish service closing"),
            );
        });

        waiting_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown reached the service operation fence");
        assert!(matches!(closing_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

        release.wait();
        assert!(build.join().expect("join entered index build"));
        closing_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown entered closing after the build drained");
        shutdown.join().expect("join index shutdown");

        let file_count = index_service.index_file_list.read().len();
        let safe_offset = index_service.index_safe_phy_offset();
        assert!(!index_service.build_index_with(
            &[DispatchRequest {
                topic: CheetahString::from_slice("TestTopic"),
                commit_log_offset: 2000,
                msg_size: 100,
                store_timestamp: 1_000_000_001_000,
                keys: CheetahString::from_slice("late-key"),
                ..DispatchRequest::default()
            }],
            || panic!("closed service must not enter a late build"),
        ));
        assert!(index_service.get_and_create_last_index_file().is_none());
        assert_eq!(index_service.index_file_list.read().len(), file_count);
        assert_eq!(index_service.index_safe_phy_offset(), safe_offset);
    }

    #[test]
    fn load_restores_index_safe_offset_from_loaded_index_files_for_legacy_checkpoint() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_index_safe_legacy_load";
        let index_service = new_index_service_for_test(&temp_dir, checkpoint_name);

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });
        let index_file = index_service.index_file_list.read().last().cloned();
        index_service.flush(index_file);
        index_service.store_checkpoint.set_index_safe_phy_offset(0);
        index_service.store_checkpoint.flush().unwrap();

        let mut reloaded = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert!(reloaded.load(true));

        assert_eq!(reloaded.index_safe_phy_offset(), 1000);
    }

    #[test]
    fn load_clamps_index_safe_offset_when_unsafe_index_file_removed() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_name = "store_checkpoint_test_index_safe_clamp_removed";
        let index_service = new_index_service_for_test(&temp_dir, checkpoint_name);

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });
        let index_file = index_service.index_file_list.read().last().cloned();
        index_service.flush(index_file);
        index_service.store_checkpoint.set_index_safe_phy_offset(1100);
        index_service.store_checkpoint.set_index_msg_timestamp(0);
        index_service.store_checkpoint.flush().unwrap();

        let mut reloaded = new_index_service_for_test(&temp_dir, checkpoint_name);
        assert!(reloaded.load(false));

        assert_eq!(reloaded.index_safe_phy_offset(), 0);
    }

    #[test]
    fn build_index_skips_old_offset_before_rolling_full_file() {
        let temp_dir = tempdir().unwrap();
        let index_service =
            new_index_service_for_test_with_limits(&temp_dir, "store_checkpoint_test_old_offset_no_roll", 2);

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("new-key"),
            ..DispatchRequest::default()
        });
        let initial_total_size = index_service.get_total_size();
        assert!(initial_total_size > 0);

        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 999,
            store_timestamp: 1000000001000,
            keys: CheetahString::from_slice("old-key"),
            ..DispatchRequest::default()
        });

        assert_eq!(index_service.get_total_size(), initial_total_size);
        let result = index_service.query_offset("TestTopic", "old-key", 10, 0, i64::MAX);
        assert!(result.get_phy_offsets().is_empty());
    }

    #[test]
    fn test_query_offset_with_type_api() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir),
            ..MessageStoreConfig::default()
        });
        let temp_file = temp_dir.path().join("store_checkpoint_test_query_offset_with_type_api");
        let store_checkpoint = Arc::new(StoreCheckpoint::new(&temp_file).unwrap());
        let running_flags = Arc::new(RunningFlags::default());

        let index_service = IndexService::new(
            crate::runtime::test_scope("index-query-type-test"),
            message_store_config,
            store_checkpoint,
            running_flags,
        );

        // Test default query (no type)
        let result1 = index_service.query_offset("TestTopic", "key1", 10, 0, i64::MAX);
        assert_eq!(result1.get_phy_offsets().len(), 0); // Empty because no index files

        // Test query with INDEX_TAG_TYPE
        let result2 = index_service.query_offset_with_type(
            "TestTopic",
            "tagValue",
            10,
            0,
            i64::MAX,
            Some(MessageConst::INDEX_TAG_TYPE),
        );
        assert_eq!(result2.get_phy_offsets().len(), 0); // Empty because no index files

        // Verify both methods work without panicking
    }

    #[test]
    fn query_offset_with_negative_max_num_returns_empty_result() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir),
            ..MessageStoreConfig::default()
        });
        let temp_file = temp_dir.path().join("store_checkpoint_test_negative_max_num");
        let store_checkpoint = Arc::new(StoreCheckpoint::new(&temp_file).unwrap());
        let running_flags = Arc::new(RunningFlags::default());

        let index_service = IndexService::new(
            crate::runtime::test_scope("index-negative-max-test"),
            message_store_config,
            store_checkpoint,
            running_flags,
        );

        let result = index_service.query_offset("TestTopic", "key1", -1, 0, i64::MAX);

        assert!(result.get_phy_offsets().is_empty());
        assert_eq!(result.get_index_last_update_timestamp(), 0);
        assert_eq!(result.get_index_last_update_phyoffset(), 0);
    }

    #[test]
    fn destroy_outcome_retains_failed_index_identity_until_retry() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_destroy_retry");
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });
        let index_file = index_service
            .index_file_list
            .read()
            .last()
            .cloned()
            .expect("index file");
        assert!(index_file.hold_for_testing());

        assert!(!index_service.destroy_with_outcome());
        assert!(index_service
            .index_file_list
            .read()
            .last()
            .is_some_and(|current| Arc::ptr_eq(current, &index_file)));

        index_file.release_for_testing();
        assert!(index_service.destroy_with_outcome());
        assert!(index_service.index_file_list.read().is_empty());
    }

    #[test]
    fn shutdown_retains_index_identity_and_destroy_retry_capability() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_shutdown_destroy");
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });
        let index_file = index_service
            .index_file_list
            .read()
            .last()
            .cloned()
            .expect("index file");
        let file_name = index_file.get_file_name().clone();
        assert!(index_file.hold_for_testing());

        index_service.shutdown();

        assert_eq!(index_service.index_file_list.read().len(), 1);
        assert!(Path::new(file_name.as_str()).exists());
        assert!(!index_file.put_key("late-key", 2000, 1_000_000_001_000));
        assert!(!index_service.destroy_with_outcome());
        assert!(index_service
            .index_file_list
            .read()
            .last()
            .is_some_and(|current| Arc::ptr_eq(current, &index_file)));
        assert!(Path::new(file_name.as_str()).exists());

        index_file.release_for_testing();
        assert!(index_service.destroy_with_outcome());
        assert!(index_service.index_file_list.read().is_empty());
        assert!(!Path::new(file_name.as_str()).exists());
    }

    #[test]
    fn expired_cleanup_retains_failed_index_identity_until_retry() {
        let temp_dir = tempdir().unwrap();
        let index_service = new_index_service_for_test(&temp_dir, "store_checkpoint_test_expired_retry");
        index_service.build_index(&DispatchRequest {
            topic: CheetahString::from_slice("TestTopic"),
            commit_log_offset: 1000,
            msg_size: 100,
            store_timestamp: 1000000000000,
            keys: CheetahString::from_slice("key1"),
            ..DispatchRequest::default()
        });
        let index_file = index_service
            .index_file_list
            .read()
            .last()
            .cloned()
            .expect("index file");
        assert!(index_file.hold_for_testing());

        index_service.delete_expired_file_list(vec![Arc::clone(&index_file)]);
        assert!(index_service
            .index_file_list
            .read()
            .last()
            .is_some_and(|current| Arc::ptr_eq(current, &index_file)));

        index_file.release_for_testing();
        index_service.delete_expired_file_list(vec![index_file]);
        assert!(index_service.index_file_list.read().is_empty());
    }
}
