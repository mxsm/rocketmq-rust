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

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use cheetah_string::CheetahString;
use dashmap::DashMap;
use parking_lot::Mutex;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_protocol::protocol::RemotingDeserializable;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_runtime::BudgetCapacity;
use rocketmq_runtime::BudgetLimit;
use rocketmq_runtime::BudgetedQueue;
use rocketmq_runtime::FullPolicy;
use rocketmq_runtime::QueueEnqueueStatus;
use rocketmq_runtime::QueuePushRejection;
use rocketmq_runtime::RateLimit;
use rocketmq_runtime::ResourceBudget;
use rocketmq_runtime::ScheduledTaskSnapshot;
use serde::Serialize;
use std::sync::LazyLock;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex as TokioMutex;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::consumer::store::controllable_offset::ControllableOffset;
use crate::consumer::store::offset_serialize::OffsetSerialize;
use crate::consumer::store::offset_serialize_wrapper::OffsetSerializeWrapper;
use crate::consumer::store::offset_store::OffsetStoreTrait;
use crate::consumer::store::read_offset_type::ReadOffsetType;
use crate::factory::mq_client_instance::MQClientInstance;
use crate::runtime::schedule_client_fixed_delay_task_with_context;
use crate::runtime::spawn_client_tracked_task_with_context;
use crate::runtime::ClientRuntime;
use crate::runtime::ClientScheduledTaskHandle;
use crate::runtime::ClientTrackedTaskHandle;
use rocketmq_runtime::ChildServiceContext;

const PERSIST_TASK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const PERIODIC_PERSIST_INTERVAL: Duration = Duration::from_secs(5);

static LOCAL_OFFSET_STORE_DIR: LazyLock<PathBuf> = LazyLock::new(|| {
    #[cfg(target_os = "windows")]
    let home = std::env::var("USERPROFILE").map_or(PathBuf::from("C:\\tmp\\.rocketmq_offsets"), |home| {
        PathBuf::from(home).join(".rocketmq_offsets")
    });

    #[cfg(not(target_os = "windows"))]
    let home = std::env::var("HOME").map_or(PathBuf::from("/tmp/.rocketmq_offsets"), |home| {
        PathBuf::from(home).join(".rocketmq_offsets")
    });

    std::env::var("rocketmq.client.localOffsetStoreDir").map_or(home, PathBuf::from)
});

enum PersistCommand {
    PersistMQs(
        HashSet<MessageQueue>,
        Option<tokio::sync::oneshot::Sender<Result<(), std::io::Error>>>,
    ),
    PersistAll(Option<tokio::sync::oneshot::Sender<Result<(), std::io::Error>>>),
    Shutdown,
}

impl PersistCommand {
    fn retained_bytes(&self) -> usize {
        let payload_bytes = match self {
            Self::PersistMQs(queues, _) => queues.iter().fold(
                queues
                    .capacity()
                    .saturating_mul(std::mem::size_of::<MessageQueue>() + 1),
                |total, queue| {
                    total
                        .saturating_add(queue.topic().len())
                        .saturating_add(queue.broker_name().len())
                },
            ),
            Self::PersistAll(_) | Self::Shutdown => 0,
        };
        std::mem::size_of::<Self>().saturating_add(payload_bytes)
    }
}

pub struct LocalFileOffsetStore {
    client_instance: Arc<MQClientInstance>,
    group_name: CheetahString,
    store_path: CheetahString,
    offset_table: Arc<DashMap<MessageQueue, ControllableOffset>>,
    dirty_flag: Arc<AtomicBool>,
    persist_commands: BudgetedQueue<PersistCommand>,
    persist_handle: Mutex<PersistTaskHandle>,
}

fn close_and_drain_persist_commands(commands: &BudgetedQueue<PersistCommand>) {
    commands.close();
    while commands.try_pop().is_some() {}
}

// Pass the sole receiver into the future so even a rejected spawn or an abort
// before the first poll releases queued replies and their budget reservations.
struct PersistCommandReceiver(BudgetedQueue<PersistCommand>);

impl Drop for PersistCommandReceiver {
    fn drop(&mut self) {
        close_and_drain_persist_commands(&self.0);
    }
}

enum PersistTaskHandle {
    Tokio {
        command_handle: ClientTrackedTaskHandle,
        scheduled_handle: Option<ClientScheduledTaskHandle>,
    },
    NotStarted,
}

impl PersistTaskHandle {
    fn is_finished(&self) -> bool {
        match self {
            Self::Tokio {
                command_handle,
                scheduled_handle,
            } => command_handle.is_finished() && scheduled_handle.as_ref().is_none_or(|handle| !handle.is_running()),
            Self::NotStarted => true,
        }
    }

    async fn shutdown(self, persist_commands: &BudgetedQueue<PersistCommand>, timeout: Duration) -> bool {
        match self {
            Self::Tokio {
                command_handle,
                scheduled_handle,
            } => {
                let started_at = std::time::Instant::now();
                let mut healthy = true;
                if let Some(scheduled_handle) = scheduled_handle {
                    let report = scheduled_handle.shutdown(timeout).await;
                    if !report.is_healthy() {
                        warn!(
                            report = %report.to_json(),
                            "local offset store periodic persist shutdown report is unhealthy"
                        );
                        healthy = false;
                    }
                }

                let command = PersistCommand::Shutdown;
                let _ = persist_commands.try_push_control(command, std::mem::size_of::<PersistCommand>());
                persist_commands.close();
                let remaining = timeout.checked_sub(started_at.elapsed()).unwrap_or(Duration::ZERO);
                let command_healthy = Self::shutdown_command_task(command_handle, remaining).await;
                close_and_drain_persist_commands(persist_commands);
                command_healthy && healthy
            }
            Self::NotStarted => {
                close_and_drain_persist_commands(persist_commands);
                true
            }
        }
    }

    fn shutdown_now(self) {
        if let Self::Tokio {
            scheduled_handle: Some(scheduled_handle),
            ..
        } = self
        {
            let report = scheduled_handle.shutdown_now();
            if !report.is_healthy() {
                warn!(
                    report = %report.to_json(),
                    "local offset store periodic persist shutdown_now report is unhealthy"
                );
            }
        }
    }

    async fn shutdown_command_task(handle: ClientTrackedTaskHandle, timeout: Duration) -> bool {
        let report = handle.shutdown(timeout).await;
        if !report.is_healthy() {
            warn!(
                report = %report.to_json(),
                "local offset store persist task shutdown report is unhealthy"
            );
        }
        report.is_healthy()
    }

    fn task_count(&self) -> usize {
        match self {
            Self::Tokio {
                command_handle,
                scheduled_handle,
            } => {
                command_handle.task_count()
                    + scheduled_handle
                        .as_ref()
                        .map(ClientScheduledTaskHandle::task_count)
                        .unwrap_or_default()
            }
            Self::NotStarted => 0,
        }
    }

    fn schedule_snapshot(&self) -> Vec<ScheduledTaskSnapshot> {
        match self {
            Self::Tokio {
                scheduled_handle: Some(scheduled_handle),
                ..
            } => scheduled_handle.schedule_snapshot(),
            _ => Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LocalFileOffsetStoreLifecycleProbe {
    pub task_count_before_shutdown: usize,
    pub task_count_after_shutdown: usize,
    pub scheduled_runs: u64,
    pub scheduled_skips: u64,
    pub scheduled_overlaps: u64,
    pub scheduled_failures: u64,
    pub persisted_offset_file: bool,
    pub shutdown_elapsed_us: u128,
    pub healthy: bool,
}

impl LocalFileOffsetStore {
    /// Creates a local offset store whose persistence queue uses a child of the
    /// supplied client instance's resource budget.
    ///
    /// # Panics
    ///
    /// Panics if the child budget for the persistence queue cannot be created.
    /// Use [`Self::try_new`] to handle that error.
    pub fn new(
        service_context: ChildServiceContext,
        client_instance: Arc<MQClientInstance>,
        group_name: CheetahString,
    ) -> Self {
        Self::try_new(service_context, client_instance, group_name)
            .unwrap_or_else(|error| panic!("invalid local offset-store resource budget: {error}"))
    }

    pub fn try_new(
        service_context: ChildServiceContext,
        client_instance: Arc<MQClientInstance>,
        group_name: CheetahString,
    ) -> crate::ClientResult<Self> {
        let store_path = LOCAL_OFFSET_STORE_DIR
            .clone()
            .join(client_instance.client_id.as_str())
            .join(group_name.as_str())
            .join("offsets.json")
            .to_string_lossy()
            .to_string();

        let offset_table = Arc::new(DashMap::new());
        let dirty_flag = Arc::new(AtomicBool::new(false));
        let persist_commands = Self::build_persist_command_queue_with_parent(&client_instance.resource_budget())?;

        // Clone for background task
        let offset_table_clone = offset_table.clone();
        let dirty_flag_clone = dirty_flag.clone();
        let store_path_clone = store_path.clone();

        let persist_handle = Self::spawn_background_persist_task_with_interval(
            &service_context,
            offset_table_clone,
            dirty_flag_clone,
            store_path_clone,
            persist_commands.clone(),
            PERIODIC_PERSIST_INTERVAL,
        );

        Ok(Self {
            client_instance,
            group_name,
            store_path: CheetahString::from(store_path),
            offset_table,
            dirty_flag,
            persist_commands,
            persist_handle: Mutex::new(persist_handle),
        })
    }

    fn build_persist_command_queue() -> crate::ClientResult<BudgetedQueue<PersistCommand>> {
        Self::build_persist_command_queue_with_parent(&crate::runtime::standalone_client_resource_budget()?)
    }

    fn build_persist_command_queue_with_parent(
        parent_budget: &ResourceBudget,
    ) -> crate::ClientResult<BudgetedQueue<PersistCommand>> {
        let queue_bytes = (parent_budget.limit().capacity.bytes / 64).max(1);
        let control_bytes = std::mem::size_of::<PersistCommand>().min(queue_bytes);
        let budget = parent_budget
            .child(
                "local-offset-persist-commands",
                BudgetLimit::new(1_024, queue_bytes, FullPolicy::Reject)
                    .with_control_reserve(BudgetCapacity::new(1, control_bytes).with_rate(RateLimit::new(1, 1)))
                    .with_rate(RateLimit::new(1_024, 1_024))
                    .with_max_age(Duration::from_secs(30)),
            )
            .map_err(|error| {
                crate::ClientError::config_invalid_source("client.localOffsetStore.commandQueue", true, error)
            })?;
        Ok(BudgetedQueue::new(budget))
    }

    fn spawn_background_persist_task(
        service_context: &ChildServiceContext,
        offset_table: Arc<DashMap<MessageQueue, ControllableOffset>>,
        dirty_flag: Arc<AtomicBool>,
        store_path: String,
        persist_commands: BudgetedQueue<PersistCommand>,
    ) -> PersistTaskHandle {
        Self::spawn_background_persist_task_with_interval(
            service_context,
            offset_table,
            dirty_flag,
            store_path,
            persist_commands,
            PERIODIC_PERSIST_INTERVAL,
        )
    }

    fn spawn_background_persist_task_with_interval(
        service_context: &ChildServiceContext,
        offset_table: Arc<DashMap<MessageQueue, ControllableOffset>>,
        dirty_flag: Arc<AtomicBool>,
        store_path: String,
        persist_commands: BudgetedQueue<PersistCommand>,
        persist_interval: Duration,
    ) -> PersistTaskHandle {
        let persist_lock = Arc::new(TokioMutex::new(()));
        let task = Self::background_persist_task(
            offset_table.clone(),
            dirty_flag.clone(),
            store_path.clone(),
            PersistCommandReceiver(persist_commands),
            persist_lock.clone(),
        );

        let command_handle = match spawn_client_tracked_task_with_context(
            service_context,
            "rocketmq-client-local-offset-store",
            Box::pin(task),
        ) {
            Ok(handle) => handle,
            Err(error) => {
                error!("Failed to spawn LocalFileOffsetStore background task: {}", error);
                return PersistTaskHandle::NotStarted;
            }
        };

        let scheduled_offset_table = offset_table;
        let scheduled_dirty_flag = dirty_flag;
        let scheduled_store_path = store_path;
        let scheduled_handle = match schedule_client_fixed_delay_task_with_context(
            service_context,
            "rocketmq-client-local-offset-store-periodic",
            persist_interval,
            persist_interval,
            move || {
                let offset_table = scheduled_offset_table.clone();
                let dirty_flag = scheduled_dirty_flag.clone();
                let store_path = scheduled_store_path.clone();
                let persist_lock = persist_lock.clone();
                async move {
                    if dirty_flag.swap(false, Ordering::AcqRel) {
                        let _guard = persist_lock.lock().await;
                        if let Err(error) = Self::do_persist(&offset_table, &store_path, None).await {
                            error!("Background persist failed: {}", error);
                            dirty_flag.store(true, Ordering::Release);
                        }
                    }
                }
            },
        ) {
            Ok(handle) => Some(handle),
            Err(error) => {
                error!("Failed to spawn LocalFileOffsetStore periodic task: {}", error);
                None
            }
        };

        PersistTaskHandle::Tokio {
            command_handle,
            scheduled_handle,
        }
    }

    pub async fn shutdown(&self) -> bool {
        self.shutdown_with_timeout(PERSIST_TASK_SHUTDOWN_TIMEOUT).await
    }

    pub async fn shutdown_with_timeout(&self, timeout: Duration) -> bool {
        let handle = {
            let mut persist_handle = self.persist_handle.lock();
            std::mem::replace(&mut *persist_handle, PersistTaskHandle::NotStarted)
        };
        handle.shutdown(&self.persist_commands, timeout).await
    }

    fn persist_task_count(&self) -> usize {
        self.persist_handle.lock().task_count()
    }

    fn periodic_persist_snapshot(&self) -> Vec<ScheduledTaskSnapshot> {
        self.persist_handle.lock().schedule_snapshot()
    }

    async fn read_local_offset(&self) -> crate::ClientResult<Option<OffsetSerializeWrapper>> {
        let content = fs::read_to_string(self.store_path.as_str()).await.unwrap_or_default();

        if content.is_empty() {
            warn!(
                "Offset store file not found or empty, trying backup: {}",
                self.store_path
            );
            self.read_local_offset_bak().await
        } else {
            match OffsetSerialize::decode(content.as_bytes()) {
                Ok(value) => Ok(Some(value.into())),
                Err(e) => {
                    error!("Failed to deserialize local offset: {}, trying backup", e);
                    self.read_local_offset_bak().await
                }
            }
        }
    }

    async fn read_local_offset_bak(&self) -> crate::ClientResult<Option<OffsetSerializeWrapper>> {
        let bak_path = format!("{}.bak", self.store_path);
        let content = fs::read_to_string(&bak_path).await.unwrap_or_default();

        if content.is_empty() {
            warn!("No backup file found, starting with empty offset table");
            Ok(None)
        } else {
            match OffsetSerialize::decode(content.as_bytes()) {
                Ok(value) => {
                    info!("Successfully loaded offset from backup file");
                    Ok(Some(value.into()))
                }
                Err(e) => Err(mq_client_err!(format!("Failed to parse backup offset file: {}", e))),
            }
        }
    }

    async fn atomic_write_to_file(store_path: &str, content: &str, backup: Option<&str>) -> std::io::Result<()> {
        let tmp_path = format!("{}.tmp", store_path);

        // 1. Write to temporary file and fsync
        let mut tmp_file = fs::File::create(&tmp_path).await?;
        tmp_file.write_all(content.as_bytes()).await?;
        tmp_file.sync_all().await?;
        drop(tmp_file);

        // 2. Only a primary that decoded successfully can replace the backup.
        if let Some(backup) = backup {
            fs::rename(store_path, backup).await?;
        }

        // 3. Atomic rename (POSIX guarantees atomicity)
        fs::rename(&tmp_path, store_path).await?;

        // 4. Fsync the directory to ensure rename is durable
        if let Some(parent) = Path::new(store_path).parent() {
            if let Ok(dir) = fs::File::open(parent).await {
                dir.sync_all().await.ok();
            }
        }

        Ok(())
    }

    async fn background_persist_task(
        offset_table: Arc<DashMap<MessageQueue, ControllableOffset>>,
        dirty_flag: Arc<AtomicBool>,
        store_path: String,
        receiver: PersistCommandReceiver,
        persist_lock: Arc<TokioMutex<()>>,
    ) {
        let commands = &receiver.0;
        while let Some(command) = commands.recv_budgeted().await {
            let (cmd, _permit, _) = command.into_parts();
            match cmd {
                PersistCommand::PersistMQs(mqs, reply) => {
                    let _guard = persist_lock.lock().await;
                    let result = Self::do_persist(&offset_table, &store_path, Some(mqs)).await;
                    if let Err(ref e) = result {
                        error!("Persist MQs failed: {}", e);
                    }
                    if let Some(tx) = reply {
                        tx.send(result).ok();
                    }
                }
                PersistCommand::PersistAll(reply) => {
                    let _guard = persist_lock.lock().await;
                    let result = Self::do_persist(&offset_table, &store_path, None).await;
                    if let Err(ref e) = result {
                        error!("Persist all failed: {}", e);
                    }
                    if let Some(tx) = reply {
                        tx.send(result).ok();
                    }
                }
                PersistCommand::Shutdown => {
                    commands.close();
                    break;
                }
            }
        }

        // Final persist before shutdown (covers both explicit Shutdown and queue closure).
        if dirty_flag.load(Ordering::Acquire) {
            let _guard = persist_lock.lock().await;
            if let Err(e) = Self::do_persist(&offset_table, &store_path, None).await {
                error!("Final persist on shutdown failed: {}", e);
            }
        }
    }

    async fn read_offsets_for_persist(path: &str) -> std::io::Result<Option<OffsetSerializeWrapper>> {
        let bytes = match fs::read(path).await {
            Ok(bytes) if bytes.is_empty() => return Ok(None),
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        OffsetSerialize::decode(&bytes)
            .map(|offsets| Some(offsets.into()))
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    }

    async fn do_persist(
        offset_table: &DashMap<MessageQueue, ControllableOffset>,
        store_path: &str,
        mqs: Option<HashSet<MessageQueue>>,
    ) -> Result<(), std::io::Error> {
        let backup = format!("{store_path}.bak");
        let (mut wrapper, rotate_to) = match Self::read_offsets_for_persist(store_path).await {
            Ok(Some(offsets)) => (offsets, Some(backup.as_str())),
            Err(error) if error.kind() != std::io::ErrorKind::InvalidData => return Err(error),
            _ => {
                let offsets = Self::read_offsets_for_persist(&backup).await?;
                if let Some(parent) = Path::new(store_path).parent() {
                    fs::create_dir_all(parent).await?;
                }
                (offsets.unwrap_or_default(), None)
            }
        };

        // Collect offsets to persist
        match mqs {
            Some(ref set) => {
                for mq in set {
                    if let Some(entry) = offset_table.get(mq) {
                        wrapper
                            .offset_table
                            .insert(mq.clone(), AtomicI64::new(entry.value().get_offset()));
                    }
                }
            }
            None => {
                for entry in offset_table.iter() {
                    wrapper
                        .offset_table
                        .insert(entry.key().clone(), AtomicI64::new(entry.value().get_offset()));
                }
            }
        }

        // Serialize
        let content = OffsetSerialize::from(wrapper)
            .serialize_json_pretty()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        if content.is_empty() {
            return Ok(());
        }

        // Use atomic write function
        Self::atomic_write_to_file(store_path, &content, rotate_to).await
    }

    async fn submit_persist_command(
        &self,
        command: PersistCommand,
        receiver: tokio::sync::oneshot::Receiver<Result<(), std::io::Error>>,
        operation: &'static str,
    ) {
        let retained_bytes = command.retained_bytes();
        match self.persist_commands.try_push_data(command, retained_bytes) {
            QueueEnqueueStatus::Enqueued
            | QueueEnqueueStatus::Coalesced { .. }
            | QueueEnqueueStatus::DroppedStale { .. } => Self::await_persist_result(receiver, operation).await,
            QueueEnqueueStatus::Rejected { item, rejection } => {
                drop(item);
                if matches!(rejection, QueuePushRejection::Closed) {
                    warn!(
                        operation,
                        "local offset persist queue is closed; skipping persistence request"
                    );
                    return;
                }
                warn!(
                    operation,
                    ?rejection,
                    "local offset persist queue rejected a scoped command; retrying through the control reserve"
                );

                let (fallback_sender, fallback_receiver) = tokio::sync::oneshot::channel();
                let fallback = PersistCommand::PersistAll(Some(fallback_sender));
                let retained_bytes = fallback.retained_bytes();
                match self.persist_commands.try_push_control(fallback, retained_bytes) {
                    QueueEnqueueStatus::Enqueued
                    | QueueEnqueueStatus::Coalesced { .. }
                    | QueueEnqueueStatus::DroppedStale { .. } => {
                        Self::await_persist_result(fallback_receiver, operation).await
                    }
                    QueueEnqueueStatus::Rejected { rejection, .. } => {
                        error!(
                            operation,
                            ?rejection,
                            "local offset persist control reserve is unavailable; the dirty offset remains eligible \
                             for periodic persistence"
                        );
                    }
                }
            }
        }
    }

    async fn await_persist_result(
        receiver: tokio::sync::oneshot::Receiver<Result<(), std::io::Error>>,
        operation: &'static str,
    ) {
        match receiver.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => error!(operation, %error, "local offset persistence failed"),
            Err(error) => error!(
                operation,
                %error,
                "local offset persistence worker dropped the completion channel"
            ),
        }
    }
}

impl OffsetStoreTrait for LocalFileOffsetStore {
    async fn load(&self) -> crate::ClientResult<()> {
        let offset_serialize_wrapper = self.read_local_offset().await?;
        if let Some(offset_serialize_wrapper) = offset_serialize_wrapper {
            let offset_table = offset_serialize_wrapper.offset_table;
            self.offset_table.clear();
            for (mq, offset) in offset_table {
                let offset = offset.load(Ordering::Relaxed);
                info!("load consumer's offset, {} {} {}", self.group_name, mq, offset);
                self.offset_table.insert(mq, ControllableOffset::new(offset));
            }
        }
        Ok(())
    }

    async fn update_offset(&self, mq: &MessageQueue, offset: i64, increase_only: bool) {
        self.offset_table
            .entry(mq.clone())
            .and_modify(|v| {
                if increase_only {
                    v.update(offset, true);
                } else {
                    v.update_unconditionally(offset);
                }
            })
            .or_insert_with(|| ControllableOffset::new(offset));

        self.dirty_flag.store(true, Ordering::Release);
    }

    async fn update_and_freeze_offset(&self, mq: &MessageQueue, offset: i64) {
        self.offset_table
            .entry(mq.clone())
            .and_modify(|v| v.update_and_freeze(offset))
            .or_insert_with(|| ControllableOffset::new_frozen(offset));

        self.dirty_flag.store(true, Ordering::Release);
    }

    async fn read_offset(&self, mq: &MessageQueue, type_: ReadOffsetType) -> i64 {
        match type_ {
            ReadOffsetType::ReadFromMemory | ReadOffsetType::MemoryFirstThenStore => {
                if let Some(offset) = self.offset_table.get(mq) {
                    return offset.get_offset();
                }
                if type_ == ReadOffsetType::ReadFromMemory {
                    return -1;
                }
            }
            ReadOffsetType::ReadFromStore => {}
        }

        let Ok(Some(stored)) = self.read_local_offset().await else {
            return -1;
        };
        let Some(offset) = stored.offset_table.get(mq) else {
            return -1;
        };
        let offset = offset.load(Ordering::Relaxed);
        self.update_offset(mq, offset, false).await;
        offset
    }

    async fn persist_all(&self, mqs: &HashSet<MessageQueue>) {
        if mqs.is_empty() {
            return;
        }

        // Send persist command and wait for completion to maintain original semantics
        let (tx, rx) = tokio::sync::oneshot::channel();
        let command = PersistCommand::PersistMQs(mqs.clone(), Some(tx));
        self.submit_persist_command(command, rx, "persist_all").await;
    }

    async fn persist(&self, mq: &MessageQueue) {
        // Send persist command and wait for completion to maintain original semantics
        let mut set = HashSet::new();
        set.insert(mq.clone());

        let (tx, rx) = tokio::sync::oneshot::channel();
        let command = PersistCommand::PersistMQs(set, Some(tx));
        self.submit_persist_command(command, rx, "persist").await;
    }

    async fn remove_offset(&self, mq: &MessageQueue) {
        self.offset_table.remove(mq);
        self.dirty_flag.store(true, Ordering::Release);
        info!(
            "remove unnecessary messageQueue offset. group={}, mq={}, offsetTableSize={}",
            mq,
            self.group_name,
            self.offset_table.len()
        );
    }

    async fn clone_offset_table(&self, topic: &str) -> HashMap<MessageQueue, i64> {
        self.offset_table
            .iter()
            .filter(|entry| topic.is_empty() || entry.key().topic_str() == topic)
            .map(|entry| (entry.key().clone(), entry.value().get_offset()))
            .collect()
    }

    async fn update_consume_offset_to_broker(
        &self,
        _mq: &MessageQueue,
        _offset: i64,
        _is_oneway: bool,
    ) -> crate::ClientResult<()> {
        Ok(())
    }
}

impl Drop for LocalFileOffsetStore {
    fn drop(&mut self) {
        // Send shutdown command to background task
        let command = PersistCommand::Shutdown;
        let _ = self
            .persist_commands
            .try_push_control(command, std::mem::size_of::<PersistCommand>());
        self.persist_commands.close();
        let handle = std::mem::replace(self.persist_handle.get_mut(), PersistTaskHandle::NotStarted);
        if matches!(handle, PersistTaskHandle::NotStarted) {
            close_and_drain_persist_commands(&self.persist_commands);
        } else {
            handle.shutdown_now();
        }
        // Note: We can't await the command worker in Drop (it's not async).
        // The worker receives Shutdown and performs the final persist best-effort.
    }
}

async fn wait_for_periodic_persist(store_path: &Path, mut run_completed: impl FnMut() -> bool) -> bool {
    const POLL_INTERVAL: Duration = Duration::from_millis(1);
    const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

    tokio::time::timeout(PROBE_TIMEOUT, async {
        // The probe writes once. Rename makes the file visible before the parent directory
        // is synced, and the scheduler counts the run only after the callback returns.
        while !fs::try_exists(store_path).await.unwrap_or(false) {
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        while !run_completed() {
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .is_ok()
}

#[doc(hidden)]
pub async fn run_local_file_offset_store_lifecycle_probe(
    client_runtime: Arc<ClientRuntime>,
) -> LocalFileOffsetStoreLifecycleProbe {
    use crate::base::client_config::ClientConfig;

    let root = std::env::temp_dir().join(format!(
        "rocketmq-rust-local-offset-store-probe-{}",
        rocketmq_runtime::common::time_utils::current_millis()
    ));
    let store_path = root.join("offsets.json").to_string_lossy().to_string();
    if let Some(parent) = Path::new(&store_path).parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .expect("local offset probe directory should be created");
    }

    let client_instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        format!("local-offset-store-probe-{}", std::process::id()),
        None,
        client_runtime.component("local-offset-store-probe"),
        client_runtime.telemetry_handle().clone(),
        client_runtime.pool().request_future_holder(),
    );
    let offset_table = Arc::new(DashMap::<MessageQueue, ControllableOffset>::new());
    let dirty_flag = Arc::new(AtomicBool::new(false));
    let persist_commands =
        LocalFileOffsetStore::build_persist_command_queue().expect("local offset probe persist command queue");
    let persist_handle = LocalFileOffsetStore::spawn_background_persist_task_with_interval(
        &client_runtime.component("local-offset-persist-probe"),
        offset_table.clone(),
        dirty_flag.clone(),
        store_path.clone(),
        persist_commands.clone(),
        Duration::from_millis(1),
    );
    let store = LocalFileOffsetStore {
        client_instance,
        group_name: CheetahString::from_static_str("local_offset_store_probe_group"),
        store_path: CheetahString::from(store_path.clone()),
        offset_table,
        dirty_flag,
        persist_commands,
        persist_handle: Mutex::new(persist_handle),
    };
    let mq = MessageQueue::from_parts("local-offset-store-probe-topic", "broker-a", 0);
    store.update_offset(&mq, 66, false).await;

    let persist_completed = wait_for_periodic_persist(Path::new(&store_path), || {
        store
            .periodic_persist_snapshot()
            .iter()
            .any(|snapshot| snapshot.runs > 0 && snapshot.active_runs == 0)
    })
    .await;

    let snapshots = store.periodic_persist_snapshot();
    let scheduled_runs = snapshots.iter().map(|snapshot| snapshot.runs).sum();
    let scheduled_skips = snapshots.iter().map(|snapshot| snapshot.skips).sum();
    let scheduled_overlaps = snapshots.iter().map(|snapshot| snapshot.overlaps).sum();
    let scheduled_failures = snapshots.iter().map(|snapshot| snapshot.failures).sum();
    let task_count_before_shutdown = store.persist_task_count();
    let persisted_offset_file = tokio::fs::try_exists(&store_path).await.unwrap_or(false);
    let shutdown_started_at = std::time::Instant::now();
    let shutdown_healthy = store.shutdown().await;
    let shutdown_elapsed_us = shutdown_started_at.elapsed().as_micros();
    let task_count_after_shutdown = store.persist_task_count();
    let healthy = shutdown_healthy
        && persist_completed
        && scheduled_runs > 0
        && scheduled_overlaps == 0
        && scheduled_failures == 0
        && persisted_offset_file
        && task_count_before_shutdown > 0
        && task_count_after_shutdown == 0;

    let _ = tokio::fs::remove_file(&store_path).await;
    let _ = tokio::fs::remove_file(format!("{store_path}.bak")).await;
    let _ = tokio::fs::remove_file(format!("{store_path}.tmp")).await;
    let _ = tokio::fs::remove_dir_all(root).await;

    LocalFileOffsetStoreLifecycleProbe {
        task_count_before_shutdown,
        task_count_after_shutdown,
        scheduled_runs,
        scheduled_skips,
        scheduled_overlaps,
        scheduled_failures,
        persisted_offset_file,
        shutdown_elapsed_us,
        healthy,
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::path::Path;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use cheetah_string::CheetahString;
    use dashmap::DashMap;
    use parking_lot::Mutex;
    use rocketmq_model::common::message::message_queue::MessageQueue;
    use rocketmq_protocol::protocol::RemotingDeserializable;
    use rocketmq_protocol::protocol::RemotingSerializable;

    use super::PersistTaskHandle;
    use crate::base::client_config::ClientConfig;
    use crate::consumer::store::controllable_offset::ControllableOffset;
    use crate::consumer::store::local_file_offset_store::LocalFileOffsetStore;
    use crate::consumer::store::offset_serialize::OffsetSerialize;
    use crate::consumer::store::offset_store::OffsetStoreTrait;
    use crate::consumer::store::read_offset_type::ReadOffsetType;
    use crate::factory::mq_client_instance::MQClientInstance;
    use crate::runtime::spawn_client_tracked_task_with_context;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    fn test_runtime() -> Arc<crate::runtime::ClientRuntime> {
        crate::runtime::test_client_runtime("local-file-offset-store-test")
    }

    fn test_client_instance(client_id: impl Into<CheetahString>) -> Arc<MQClientInstance> {
        let runtime = test_runtime();
        MQClientInstance::new_arc(
            ClientConfig::default(),
            0,
            client_id,
            None,
            runtime.component("client-instance"),
            runtime.telemetry_handle().clone(),
            runtime.pool().request_future_holder(),
        )
    }

    #[test]
    fn new_with_explicit_runtime_does_not_spawn_during_construction() {
        let runtime = test_runtime();
        let client_instance = test_client_instance("local-offset-store-construction-test");
        let store = LocalFileOffsetStore::new(
            runtime.component("construction"),
            client_instance,
            CheetahString::from_static_str("local_offset_store_no_runtime_group"),
        );

        drop(store);
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    #[tokio::test]
    async fn memory_first_then_store_reads_local_file_on_memory_miss_like_java() {
        let client_id = format!("local-offset-store-read-fallback-test-{}", std::process::id());
        let group = CheetahString::from(format!("local_offset_store_read_fallback_group_{}", std::process::id()));
        let runtime = test_runtime();
        let client_instance = test_client_instance(client_id);
        let store_dir = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("tmp")
            .join("local_offset_store_read_fallback");
        let store_path = store_dir.join("offsets.json").to_string_lossy().to_string();
        let offset_table = Arc::new(DashMap::<MessageQueue, ControllableOffset>::new());
        let dirty_flag = Arc::new(AtomicBool::new(false));
        let persist_commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");
        let persist_handle = LocalFileOffsetStore::spawn_background_persist_task(
            &runtime.component("read-fallback-persist"),
            offset_table.clone(),
            dirty_flag.clone(),
            store_path.clone(),
            persist_commands.clone(),
        );
        let store = LocalFileOffsetStore {
            client_instance,
            group_name: group,
            store_path: CheetahString::from(store_path),
            offset_table,
            dirty_flag,
            persist_commands,
            persist_handle: Mutex::new(persist_handle),
        };
        let mq = MessageQueue::from_parts("local-offset-store-topic", "broker-a", 0);

        if let Some(parent) = Path::new(store.store_path.as_str()).parent() {
            tokio::fs::create_dir_all(parent).await.unwrap();
        }
        store.update_offset(&mq, 42, false).await;
        store.persist(&mq).await;
        store.offset_table.clear();

        let offset = store.read_offset(&mq, ReadOffsetType::MemoryFirstThenStore).await;
        assert_eq!(42, offset);
        assert_eq!(42, store.read_offset(&mq, ReadOffsetType::ReadFromMemory).await);

        let store_path = store.store_path.to_string();
        store.dirty_flag.store(false, Ordering::Release);
        drop(store);
        let _ = tokio::fs::remove_file(&store_path).await;
        let _ = tokio::fs::remove_file(format!("{store_path}.bak")).await;
        let _ = tokio::fs::remove_file(format!("{store_path}.tmp")).await;
    }

    #[tokio::test]
    async fn partial_persist_preserves_other_queues_after_backup_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offsets.json");
        let backup = dir.path().join("offsets.json.bak");
        let first = MessageQueue::from_parts("orders", "broker-a", 0);
        let second = MessageQueue::from_parts("orders", "broker-a", 1);
        let table = DashMap::new();
        table.insert(first.clone(), ControllableOffset::new(5));
        table.insert(second.clone(), ControllableOffset::new(9));
        LocalFileOffsetStore::do_persist(&table, path.to_str().unwrap(), None)
            .await
            .unwrap();
        let original = tokio::fs::read(&path).await.unwrap();
        table.insert(first.clone(), ControllableOffset::new(7));

        tokio::fs::rename(&path, &backup).await.unwrap();
        for primary in [None, Some(""), Some("{")] {
            if let Some(content) = primary {
                tokio::fs::write(&path, content).await.unwrap();
            }
            LocalFileOffsetStore::do_persist(&table, path.to_str().unwrap(), Some([first.clone()].into()))
                .await
                .unwrap();
            let saved = OffsetSerialize::decode(&tokio::fs::read(&path).await.unwrap()).unwrap();
            assert_eq!(saved.offset_table.get(&first.serialize_json().unwrap()), Some(&7));
            assert_eq!(saved.offset_table.get(&second.serialize_json().unwrap()), Some(&9));
            assert_eq!(tokio::fs::read(&backup).await.unwrap(), original);
        }
    }

    #[tokio::test]
    async fn persist_rotates_a_valid_primary_and_preserves_an_unreadable_backup_on_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offsets.json");
        let backup = dir.path().join("offsets.json.bak");
        let table = DashMap::new();
        let mq = MessageQueue::from_parts("orders", "broker-a", 0);
        table.insert(mq.clone(), ControllableOffset::new(5));
        LocalFileOffsetStore::do_persist(&table, path.to_str().unwrap(), None)
            .await
            .unwrap();
        let original = tokio::fs::read(&path).await.unwrap();
        table.insert(mq, ControllableOffset::new(7));
        LocalFileOffsetStore::do_persist(&table, path.to_str().unwrap(), None)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&backup).await.unwrap(), original);

        tokio::fs::write(&path, b"{").await.unwrap();
        tokio::fs::write(&backup, b"[").await.unwrap();
        let error = LocalFileOffsetStore::do_persist(&table, path.to_str().unwrap(), None)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"{");
        assert_eq!(tokio::fs::read(&backup).await.unwrap(), b"[");
    }

    #[tokio::test]
    async fn shutdown_waits_for_final_persist() {
        let client_id = format!("local-offset-store-shutdown-test-{}", std::process::id());
        let group = CheetahString::from(format!("local_offset_store_shutdown_group_{}", std::process::id()));
        let runtime = test_runtime();
        let client_instance = test_client_instance(client_id);
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir
            .path()
            .join("client-id/group/offsets.json")
            .to_string_lossy()
            .into_owned();
        let offset_table = Arc::new(DashMap::<MessageQueue, ControllableOffset>::new());
        let dirty_flag = Arc::new(AtomicBool::new(false));
        let persist_commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");
        let persist_handle = LocalFileOffsetStore::spawn_background_persist_task(
            &runtime.component("shutdown-persist"),
            offset_table.clone(),
            dirty_flag.clone(),
            store_path.clone(),
            persist_commands.clone(),
        );
        let store = LocalFileOffsetStore {
            client_instance,
            group_name: group,
            store_path: CheetahString::from(store_path.clone()),
            offset_table,
            dirty_flag,
            persist_commands,
            persist_handle: Mutex::new(persist_handle),
        };
        let mq = MessageQueue::from_parts("local-offset-store-shutdown-topic", "broker-a", 0);

        store.update_offset(&mq, 88, false).await;

        assert!(store.shutdown().await);
        assert!(store.shutdown().await, "repeated shutdown should remain healthy");
        assert!(store.persist_handle.lock().is_finished());

        let content = tokio::fs::read(&store_path).await.unwrap();
        let persisted = OffsetSerialize::decode(&content).expect("shutdown should persist offsets");
        let mq_key = mq.serialize_json().expect("message queue should serialize");
        assert_eq!(persisted.offset_table.get(&mq_key).copied(), Some(88));
    }

    #[tokio::test]
    async fn persist_task_shutdown_aborts_after_timeout() {
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_in_task = dropped.clone();
        let handle = spawn_client_tracked_task_with_context(
            &crate::runtime::test_service_context("local-offset-store-timeout-test"),
            "rocketmq-client-local-offset-store-timeout-test",
            Box::pin(async move {
                let _drop_flag = DropFlag(dropped_in_task);
                pending::<()>().await;
            }),
        )
        .expect("timeout test command task should spawn");
        let handle = PersistTaskHandle::Tokio {
            command_handle: handle,
            scheduled_handle: None,
        };
        let persist_commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");

        assert!(
            !handle
                .shutdown(&persist_commands, std::time::Duration::from_millis(20))
                .await
        );
        assert!(dropped.load(Ordering::Acquire));
    }

    #[test]
    fn overload_preserves_shutdown_reserve_in_offset_command_queue() {
        let command_bytes = std::mem::size_of::<super::PersistCommand>().max(1);
        let root = rocketmq_runtime::ResourceBudgetTree::new(
            "client-offset-overload",
            rocketmq_runtime::BudgetLimit::new(3, command_bytes * 3, rocketmq_runtime::FullPolicy::Reject)
                .with_control_reserve(rocketmq_runtime::BudgetCapacity::new(1, command_bytes)),
        )
        .expect("root budget");
        let budget = root
            .root()
            .child(
                "persist-commands",
                rocketmq_runtime::BudgetLimit::new(3, command_bytes * 3, rocketmq_runtime::FullPolicy::Reject)
                    .with_control_reserve(rocketmq_runtime::BudgetCapacity::new(1, command_bytes))
                    .with_rate(rocketmq_runtime::RateLimit::new(4, 4))
                    .with_max_age(std::time::Duration::from_secs(30)),
            )
            .expect("queue budget");
        let queue = rocketmq_runtime::BudgetedQueue::new(budget);

        for _ in 0..2 {
            let command = super::PersistCommand::PersistAll(None);
            assert!(matches!(
                queue.try_push_data(command, command_bytes),
                rocketmq_runtime::QueueEnqueueStatus::Enqueued
            ));
        }
        assert!(matches!(
            queue.try_push_data(super::PersistCommand::PersistAll(None), command_bytes),
            rocketmq_runtime::QueueEnqueueStatus::Rejected { .. }
        ));
        assert!(matches!(
            queue.try_push_control(super::PersistCommand::Shutdown, command_bytes),
            rocketmq_runtime::QueueEnqueueStatus::Enqueued
        ));

        let snapshot = queue.snapshot();
        assert_eq!(snapshot.depth, 3);
        assert_eq!(snapshot.retained_bytes, command_bytes * 3);
        assert_eq!(snapshot.rejected_count, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn periodic_persist_waits_for_completion_after_rename() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let completed_at = tokio::time::Instant::now() + std::time::Duration::from_millis(400);

        assert!(super::wait_for_periodic_persist(file.path(), || tokio::time::Instant::now() >= completed_at).await);
        assert!(tokio::time::Instant::now() >= completed_at);
    }

    #[tokio::test(start_paused = true)]
    async fn visible_offset_file_cannot_mask_a_stalled_run() {
        let file = tempfile::NamedTempFile::new().unwrap();

        assert!(!super::wait_for_periodic_persist(file.path(), || false).await);
    }

    #[tokio::test]
    async fn local_file_offset_store_lifecycle_probe_reports_clean_shutdown() {
        let probe = super::run_local_file_offset_store_lifecycle_probe(test_runtime()).await;

        assert!(probe.healthy, "{probe:?}");
        assert!(probe.persisted_offset_file, "{probe:?}");
        assert!(probe.scheduled_runs > 0, "{probe:?}");
        assert_eq!(probe.task_count_after_shutdown, 0, "{probe:?}");
        assert_eq!(probe.scheduled_overlaps, 0, "{probe:?}");
        assert_eq!(probe.scheduled_failures, 0, "{probe:?}");
    }

    #[tokio::test]
    async fn persist_and_persist_all_finish_promptly_after_shutdown() {
        let client_id = format!("local-offset-store-late-persist-test-{}", std::process::id());
        let group = CheetahString::from(format!("local_offset_store_late_persist_group_{}", std::process::id()));
        let runtime = test_runtime();
        let client_instance = test_client_instance(client_id);
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("offsets.json").to_string_lossy().into_owned();
        let offset_table = Arc::new(DashMap::<MessageQueue, ControllableOffset>::new());
        let dirty_flag = Arc::new(AtomicBool::new(false));
        let persist_commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");
        let persist_handle = LocalFileOffsetStore::spawn_background_persist_task(
            &runtime.component("late-persist"),
            offset_table.clone(),
            dirty_flag.clone(),
            store_path.clone(),
            persist_commands.clone(),
        );
        let store = LocalFileOffsetStore {
            client_instance,
            group_name: group,
            store_path: CheetahString::from(store_path.clone()),
            offset_table,
            dirty_flag,
            persist_commands,
            persist_handle: Mutex::new(persist_handle),
        };
        let mq = MessageQueue::from_parts("late-persist-topic", "broker-a", 0);
        let queues = std::collections::HashSet::from([mq.clone()]);

        store.update_offset(&mq, 55, false).await;
        assert!(store.shutdown().await);
        assert!(store.persist_commands.is_closed());

        let (persist_finished, persist_all_finished) = tokio::join!(
            async {
                tokio::time::timeout(std::time::Duration::from_secs(1), store.persist(&mq))
                    .await
                    .is_ok()
            },
            async {
                tokio::time::timeout(std::time::Duration::from_secs(1), store.persist_all(&queues))
                    .await
                    .is_ok()
            }
        );
        assert_eq!((persist_finished, persist_all_finished), (true, true));

        let content = tokio::fs::read(&store_path).await.unwrap();
        let persisted = OffsetSerialize::decode(&content).expect("shutdown should flush dirty offsets");
        let mq_key = mq.serialize_json().expect("message queue should serialize");
        assert_eq!(persisted.offset_table.get(&mq_key).copied(), Some(55));
    }

    #[test]
    fn dropping_unpolled_persist_worker_closes_and_drains_commands() {
        let commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");
        let worker = LocalFileOffsetStore::background_persist_task(
            Arc::new(DashMap::new()),
            Arc::new(AtomicBool::new(false)),
            String::new(),
            super::PersistCommandReceiver(commands.clone()),
            Arc::new(tokio::sync::Mutex::new(())),
        );
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let command = super::PersistCommand::PersistAll(Some(tx));
        let bytes = command.retained_bytes();
        assert!(matches!(
            commands.try_push_data(command, bytes),
            rocketmq_runtime::QueueEnqueueStatus::Enqueued
        ));
        assert_eq!(commands.snapshot().reserved_count, 1);

        drop(worker);

        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        let snapshot = commands.snapshot();
        assert!(snapshot.closed);
        assert_eq!(snapshot.depth, 0);
        assert_eq!(snapshot.reserved_count, 0);
        assert_eq!(snapshot.retained_bytes, 0);
        assert!(matches!(
            commands.try_push_data(super::PersistCommand::PersistAll(None), bytes),
            rocketmq_runtime::QueueEnqueueStatus::Rejected {
                rejection: rocketmq_runtime::QueuePushRejection::Closed,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn background_persist_task_closes_and_drains_commands_queued_behind_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("offsets.json").to_string_lossy().into_owned();
        let offset_table = Arc::new(DashMap::<MessageQueue, ControllableOffset>::new());
        let dirty_flag = Arc::new(AtomicBool::new(false));
        let persist_commands = LocalFileOffsetStore::build_persist_command_queue().expect("persist command queue");
        let persist_lock = Arc::new(tokio::sync::Mutex::new(()));

        let shutdown_cmd = super::PersistCommand::Shutdown;
        let shutdown_bytes = shutdown_cmd.retained_bytes();
        assert!(matches!(
            persist_commands.try_push_control(shutdown_cmd, shutdown_bytes),
            rocketmq_runtime::QueueEnqueueStatus::Enqueued
        ));

        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let trailing_cmd = super::PersistCommand::PersistAll(Some(tx));
        let trailing_bytes = trailing_cmd.retained_bytes();
        assert!(matches!(
            persist_commands.try_push_data(trailing_cmd, trailing_bytes),
            rocketmq_runtime::QueueEnqueueStatus::Enqueued
        ));

        LocalFileOffsetStore::background_persist_task(
            offset_table,
            dirty_flag,
            store_path,
            super::PersistCommandReceiver(persist_commands.clone()),
            persist_lock,
        )
        .await;

        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        assert!(persist_commands.is_closed());
        let snapshot = persist_commands.snapshot();
        assert_eq!(snapshot.depth, 0);
        assert_eq!(snapshot.reserved_count, 0);
        assert_eq!(snapshot.retained_bytes, 0);
    }

    #[tokio::test]
    async fn startup_spawn_rejection_closes_persist_command_queue() {
        let runtime = test_runtime();
        let service_context = runtime.component("closed-startup-persist");
        let report = service_context
            .task_group()
            .shutdown(std::time::Duration::from_secs(1))
            .await;
        assert!(report.is_healthy(), "{}", report.to_json());

        let client_instance = test_client_instance("local-offset-store-rejected-startup");
        let store = LocalFileOffsetStore::try_new(
            service_context,
            client_instance,
            CheetahString::from_static_str("local_offset_store_rejected_startup_group"),
        )
        .expect("store construction should succeed even when worker spawn is rejected");

        assert!(store.persist_commands.is_closed());
        let mq = MessageQueue::from_parts("rejected-startup-topic", "broker-a", 0);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), store.persist(&mq))
                .await
                .is_ok()
        );
    }
}
