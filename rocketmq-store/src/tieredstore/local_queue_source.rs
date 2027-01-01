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

use std::sync::Arc;

use bytes::Bytes;
use bytes::BytesMut;
use rocketmq_model::common::boundary_type::BoundaryType;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::Properties;
use rocketmq_protocol::message::frame::parse_index_frame;
use rocketmq_store_local::consume_queue::root::clamp_consume_queue_offset;
use rocketmq_tieredstore::dispatcher::local_source::LocalCqUnit;
use rocketmq_tieredstore::dispatcher::local_source::LocalIndexMessage;
use rocketmq_tieredstore::dispatcher::local_source::LocalKeyText;
use rocketmq_tieredstore::dispatcher::local_source::LocalMessage;
use rocketmq_tieredstore::dispatcher::local_source::LocalQueueRange;
use rocketmq_tieredstore::dispatcher::local_source::LocalQueueSource;
use rocketmq_tieredstore::dispatcher::local_source::LocalRecordReader;

use crate::base::select_result::SelectMappedBufferResult;
use crate::log_file::commit_log::CommitLogReadHandle;
use crate::queue::consume_queue_store::ConsumeQueueStoreTrait;
use crate::queue::local_file_consume_queue_store::ConsumeQueueStore;
use crate::queue::ArcConsumeQueue;
use crate::queue::ConsumeQueueTable;
use crate::store_error::StoreComponent;
use crate::store_error::StoreError;
use crate::store_error::StoreOperation;

/// Reads only local state. In particular, the client-facing range can include
/// older tiered messages that the dispatcher can no longer read locally.
pub(crate) struct StoreLocalQueueSource {
    queues: Arc<ConsumeQueueTable>,
    log: CommitLogReadHandle,
}

impl StoreLocalQueueSource {
    pub(crate) fn new(queues: &ConsumeQueueStore, log: CommitLogReadHandle) -> Self {
        Self {
            queues: queues.get_consume_queue_table(),
            log,
        }
    }

    fn queue(&self, topic: &str, queue_id: i32) -> Option<ArcConsumeQueue> {
        // Drop the table lock before taking a queue lock or reading mapped data.
        self.queues.lock().get(topic)?.get(&queue_id).cloned()
    }
}

fn corrupt_record() -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_STATE_CORRUPTED, StoreOperation::Read)
        .in_component(StoreComponent::TieredStore)
}

/// Passes the index values of a record to `map` while they still borrow the
/// record. The dispatcher indexes no other property, so this skips the work
/// of a full dispatch request.
fn map_index_values<T>(
    unit: &LocalCqUnit,
    record: &[u8],
    expected: Option<i64>,
    mut map: impl FnMut(i64, Option<&str>, Option<&str>) -> T,
) -> Result<T, StoreError> {
    let frame = parse_index_frame(record).map_err(|error| corrupt_record().with_source(error))?;
    if frame.store_size != unit.size || expected.is_some_and(|offset| offset != frame.commit_log_offset) {
        return Err(corrupt_record());
    }
    let property_bytes = &record[frame.properties];
    Ok(match std::str::from_utf8(property_bytes) {
        Ok(properties) => {
            let [keys, uniq_key] = index_values(properties);
            map(frame.store_timestamp, keys, uniq_key)
        }
        Err(_) => {
            let properties = String::from_utf8_lossy(property_bytes);
            let [keys, uniq_key] = index_values(&properties);
            map(frame.store_timestamp, keys, uniq_key)
        }
    })
}

fn index_values(properties: &str) -> [Option<&str>; 2] {
    Properties::get_all_from_text(
        properties,
        [
            MessageConst::PROPERTY_KEYS,
            MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
        ],
    )
}

fn index_fields(
    unit: &LocalCqUnit,
    record: &[u8],
    expected: Option<i64>,
    keys_text: &mut LocalKeyText,
) -> Result<LocalIndexMessage, StoreError> {
    map_index_values(unit, record, expected, |store_timestamp, keys, uniq_key| {
        LocalIndexMessage {
            unit: *unit,
            store_timestamp,
            keys: keys.map(|value| keys_text.push(value)),
            uniq_key: uniq_key.map(|value| keys_text.push(value)),
        }
    })
}

fn owned_index_fields(unit: &LocalCqUnit, record: &[u8], expected: Option<i64>) -> Result<LocalMessage, StoreError> {
    map_index_values(unit, record, expected, |store_timestamp, keys, uniq_key| LocalMessage {
        unit: *unit,
        store_timestamp,
        keys: keys.map(str::to_owned),
        uniq_key: uniq_key.map(str::to_owned),
        bytes: Bytes::new(),
    })
}

/// How much of a mapped CommitLog file one view covers. Records of other queues lie in between.
const VIEW_BYTES: usize = 1024 * 1024;

/// Copies records out of one view of a CommitLog file at a time.
struct ViewReader<'a> {
    log: &'a CommitLogReadHandle,
    end: i64,
    view: Option<SelectMappedBufferResult>,
    /// The last view borrowed a mapped file. Other views copy or read their whole range.
    mapped: bool,
}

impl ViewReader<'_> {
    /// Returns the position of the range in the current view.
    fn position(&self, offset: i64, size: usize) -> Option<usize> {
        let view = self.view.as_ref()?;
        let position = usize::try_from((offset as u64).checked_sub(view.start_offset())?).ok()?;
        (position.checked_add(size)? <= view.size() as usize).then_some(position)
    }

    fn move_to(&mut self, offset: i64, size: usize) -> Option<usize> {
        // Release the previous file first.
        self.view = None;
        let page = usize::try_from(self.end.saturating_sub(offset)).unwrap_or_default();
        let wanted = if self.mapped {
            page.min(VIEW_BYTES).max(size)
        } else {
            size
        };
        // Reput's bounded selection reads the committed prefix without a
        // page-residency probe. It may return a short tail, or redirect zero
        // to the new first file after retirement. Neither belongs to this unit.
        let view = self.log.get_data_bounded(offset, wanted)?;
        if view.start_offset() != offset as u64 || (view.size() as usize) < size {
            return None;
        }
        self.mapped = view.is_range_backed() && view.file_range().is_none();
        self.view = Some(view);
        Some(0)
    }
}

impl ViewReader<'_> {
    /// Copies the record into `log` and returns its range there, or None if
    /// local retention removed it.
    fn copy_record(
        &mut self,
        unit: &LocalCqUnit,
        log: &mut BytesMut,
    ) -> Result<Option<std::ops::Range<usize>>, StoreError> {
        let offset = unit.commit_log_offset;
        if offset < 0 || unit.size <= 0 {
            return Err(corrupt_record());
        }
        let end = offset.checked_add(i64::from(unit.size)).ok_or_else(corrupt_record)?;
        let size = unit.size as usize;
        let Some(position) = self.position(offset, size).or_else(|| self.move_to(offset, size)) else {
            return Ok(None);
        };
        let Some(view) = &self.view else {
            return Ok(None);
        };
        let start = log.len();
        let bytes = view.try_get_buffer().map_err(|error| {
            StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, StoreOperation::Read)
                .in_component(StoreComponent::TieredStore)
                .with_source(error)
        })?;
        log.extend_from_slice(bytes.get(position..position + size).ok_or_else(corrupt_record)?);
        // Upload can wait for a group deadline or provider retry. Keeping
        // this borrowed range alive would block a local rewrite or retirement.
        if end >= self.end {
            self.view = None;
        }
        Ok(Some(start..start + size))
    }
}

impl LocalRecordReader for ViewReader<'_> {
    fn append(&mut self, unit: &LocalCqUnit, log: &mut BytesMut) -> Result<Option<LocalMessage>, StoreError> {
        let Some(range) = self.copy_record(unit, log)? else {
            return Ok(None);
        };
        owned_index_fields(unit, &log[range], Some(unit.commit_log_offset)).map(Some)
    }

    fn append_index(
        &mut self,
        unit: &LocalCqUnit,
        log: &mut BytesMut,
        keys: &mut LocalKeyText,
    ) -> Result<Option<LocalIndexMessage>, StoreError> {
        let Some(range) = self.copy_record(unit, log)? else {
            return Ok(None);
        };
        index_fields(unit, &log[range], Some(unit.commit_log_offset), keys).map(Some)
    }
}

impl LocalQueueSource for StoreLocalQueueSource {
    fn queue_ids(&self, topic: &str) -> Vec<i32> {
        self.queues
            .lock()
            .get(topic)
            .map(|queues| queues.keys().copied().collect())
            .unwrap_or_default()
    }

    fn queue_range(&self, topic: &str, queue_id: i32) -> Option<LocalQueueRange> {
        let queue = self.queue(topic, queue_id)?;
        let queue = queue.read();
        Some(LocalQueueRange {
            min_offset: queue.get_min_offset_in_queue(),
            max_offset: queue.get_max_offset_in_queue(),
        })
    }

    fn read_units(
        &self,
        topic: &str,
        queue_id: i32,
        from: i64,
        max_count: usize,
    ) -> Result<Vec<LocalCqUnit>, StoreError> {
        let Some(queue) = self.queue(topic, queue_id) else {
            return Ok(Vec::new());
        };
        let queue = queue.read();
        let start = from.max(queue.get_min_offset_in_queue());
        if max_count == 0 || start >= queue.get_max_offset_in_queue() {
            return Ok(Vec::new());
        }
        let count = i32::try_from(max_count).unwrap_or(i32::MAX);
        let Some(units) = queue.iterate_from_with_count(start, count) else {
            return Ok(Vec::new());
        };
        Ok(units
            .take(max_count)
            .map(|unit| LocalCqUnit {
                queue_offset: unit.queue_offset,
                commit_log_offset: unit.pos,
                size: unit.size,
                tags_code: unit.tags_code,
            })
            .collect())
    }

    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let mut record = BytesMut::new();
        let mut reader = self.open_reader(0);
        Ok(reader.append(unit, &mut record)?.map(|message| LocalMessage {
            bytes: record.freeze(),
            ..message
        }))
    }

    fn open_reader(&self, end: i64) -> Box<dyn LocalRecordReader + '_> {
        Box::new(ViewReader {
            log: &self.log,
            end,
            view: None,
            mapped: false,
        })
    }

    fn upload_limit(&self) -> i64 {
        self.log.get_flushed_where().min(self.log.get_confirm_offset())
    }

    fn decode_index_message(&self, unit: &LocalCqUnit, bytes: Bytes) -> Result<Option<LocalMessage>, StoreError> {
        // Earlier direct writers could store opaque history without index
        // fields. Only broker frames are input to the CommitLog parser.
        let magic = bytes
            .get(4..8)
            .and_then(|word| word.try_into().ok())
            .map(i32::from_be_bytes);
        if magic.is_none_or(|code| rocketmq_model::common::message::MessageVersion::value_of_magic_code(code).is_err())
        {
            return Ok(None);
        }
        let message = owned_index_fields(unit, &bytes, None)?;
        Ok(Some(LocalMessage { bytes, ..message }))
    }

    fn offset_by_time(&self, topic: &str, queue_id: i32, timestamp_millis: i64) -> i64 {
        let Some(queue) = self.queue(topic, queue_id) else {
            return 0;
        };
        let queue = queue.read();
        clamp_consume_queue_offset(
            queue.get_offset_in_queue_by_time_with_boundary(timestamp_millis, BoundaryType::Lower),
            queue.get_min_offset_in_queue(),
            queue.get_max_offset_in_queue(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use dashmap::DashMap;
    use parking_lot::Mutex;
    use rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy;
    use rocketmq_store_local::mapped_file::MappedFile;
    use tempfile::TempDir;
    use tokio::sync::Notify;

    use super::*;
    use crate::base::commit_log_dispatcher::CommitLogDispatcher;
    use crate::base::dispatch_request::DispatchRequest;
    use crate::base::message_status_enum::PutMessageStatus;
    use crate::base::message_store_engine::MessageStoreEngine;
    use crate::config::flush_disk_type::FlushDiskType;
    use crate::config::message_store_config::MessageStoreConfig;
    use crate::config::store_runtime_config::StoreRuntimeConfig;
    use crate::LocalFileMessageStore;

    const TOPIC: &str = "LocalSource";
    const FILE_SIZE: i32 = 64 * 1024;

    #[derive(Default)]
    struct ReputCapture {
        requests: Mutex<Vec<DispatchRequest>>,
        changed: Notify,
    }

    impl CommitLogDispatcher for ReputCapture {
        fn dispatch(&self, request: &mut DispatchRequest) {
            if request.topic.as_str() == TOPIC {
                self.requests.lock().push(request.clone());
                self.changed.notify_one();
            }
        }
    }

    async fn populate(
        root: &TempDir,
        count: usize,
    ) -> (LocalFileMessageStore, StoreLocalQueueSource, Vec<DispatchRequest>) {
        let config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            mapped_file_size_commit_log: FILE_SIZE as _,
            ha_listen_port: 0,
            flush_disk_type: FlushDiskType::AsyncFlush,
            timer_wheel_enable: false,
            delete_when: "99".into(),
            ..Default::default()
        });
        let mut store = LocalFileMessageStore::try_new(
            config.clone(),
            MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig::default()),
            Arc::new(DashMap::new()),
            None,
            false,
            crate::runtime::test_service_context("tiered-local-source"),
        )
        .unwrap()
        .unwrap();
        store.wire_owned_root_dependencies().unwrap();
        store.init().await.unwrap();
        assert!(store.load().await);
        let capture = Arc::new(ReputCapture::default());
        store.add_dispatcher(capture.clone());
        store.start().await.unwrap();
        let log = store.get_commit_log().read_handle();
        let source = StoreLocalQueueSource::new(store.consume_queue_store_mut(), log);
        assert_eq!(source.queue_range(TOPIC, 0), None);

        for index in 0..count {
            let mut message = crate::append::test_message();
            message.metadata_mut().queue_id = 0;
            let content = message.message_mut();
            content.set_topic(TOPIC.into());
            content.set_body(Some(Bytes::from(vec![index as u8; 3000])));
            content.set_tags(format!("tag-{index}")).unwrap();
            if index != 0 {
                content.set_keys(format!("key-{index} shared")).unwrap();
                content
                    .properties_mut()
                    .set("UNIQ_KEY", &format!("id-{index}"))
                    .unwrap();
            }
            assert_eq!(
                store.put_message(message).await.put_message_status(),
                PutMessageStatus::PutOk
            );
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while store.try_flush().unwrap().durable < source.log.get_max_offset() {
                tokio::task::yield_now().await;
            }
            while capture.requests.lock().len() < count {
                capture.changed.notified().await;
            }
        })
        .await
        .unwrap();
        let requests = std::mem::take(&mut *capture.requests.lock());
        (store, source, requests)
    }

    #[tokio::test]
    async fn tiered_buffered_reads_release_the_active_file_without_probing_residency() {
        let root = TempDir::new().unwrap();
        let (mut store, source, _) = populate(&root, 12).await;
        let file = store.get_commit_log().last_mapped_file_for_testing().unwrap();
        let units = source.read_units(TOPIC, 0, 0, 12).unwrap();
        assert_eq!(units.len(), 12);
        let metrics = file.get_metrics().unwrap();
        let probes = || metrics.cache_hits() + metrics.cache_misses();
        let before = (probes(), file.lifecycle_snapshot().active_leases);
        let buffered: Vec<_> = units
            .iter()
            .map(|unit| source.read_message(unit).unwrap().unwrap())
            .collect();
        let after = (probes(), file.lifecycle_snapshot().active_leases);
        assert_eq!(
            after, before,
            "an upload group needs neither a residency probe nor an ongoing read lease"
        );
        store.shutdown().await;
        for (i, message) in buffered.iter().enumerate() {
            assert_eq!(message.unit.queue_offset, i as i64);
            assert!(message.bytes.windows(3_000).any(|body| body == [i as u8; 3_000]));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_fields_and_raw_frames_match_reput_across_commit_log_files() {
        let root = TempDir::new().unwrap();
        let (mut store, source, requests) = populate(&root, 32).await;
        let units = source.read_units(TOPIC, 0, 0, 32).unwrap();
        assert_eq!(units.len(), 32);
        assert_eq!(requests.len(), units.len());
        assert!(units.last().unwrap().commit_log_offset >= i64::from(FILE_SIZE));
        let mut group = BytesMut::from(&b"head"[..]);
        let mut expected = group.to_vec();
        let page_end = units
            .last()
            .map(|unit| unit.commit_log_offset + i64::from(unit.size))
            .unwrap();
        let mut reader = source.open_reader(page_end);
        for (index, (unit, request)) in units.iter().zip(requests).enumerate() {
            let message = source.read_message(unit).unwrap().unwrap();
            assert_eq!(message.unit.queue_offset, request.consume_queue_offset);
            assert_eq!(message.unit.commit_log_offset, request.commit_log_offset);
            assert_eq!(message.unit.size, request.msg_size);
            assert_eq!(message.unit.tags_code, request.tags_code);
            assert_ne!(message.unit.tags_code, 0);
            assert_eq!(message.store_timestamp, request.store_timestamp);
            assert_eq!(message.keys.as_deref().unwrap_or_default(), request.keys.as_str());
            assert_eq!(message.uniq_key.as_deref(), request.uniq_key.as_deref());
            assert_eq!(message.keys, (index != 0).then(|| format!("key-{index} shared")));
            assert_eq!(message.uniq_key, (index != 0).then(|| format!("id-{index}")));
            let stored = source
                .log
                .get_message(request.commit_log_offset, request.msg_size)
                .unwrap();
            assert_eq!(message.bytes.as_ref(), stored.get_buffer());
            // A group takes the same records and fields without a buffer per record.
            let appended = reader.append(unit, &mut group).unwrap().unwrap();
            expected.extend_from_slice(stored.get_buffer());
            assert!(appended.bytes.is_empty());
            assert_eq!(
                LocalMessage {
                    bytes: message.bytes.clone(),
                    ..appended
                },
                message
            );
        }
        assert_eq!(group, expected);
        drop(reader);
        store.shutdown().await;
    }

    #[test]
    fn index_values_borrow_the_record_without_a_temporary_key_buffer() {
        use rocketmq_protocol::message::frame::encode_frame;

        let mut properties = Properties::new();
        properties.set(MessageConst::PROPERTY_KEYS, "key-1 shared").unwrap();
        properties
            .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "id-1")
            .unwrap();
        let message = rocketmq_model::message::StoredMessage {
            topic: TOPIC.into(),
            body: Some(Bytes::new()),
            properties,
            meta: rocketmq_model::message::StoreMeta {
                commit_log_offset: 8,
                store_timestamp: 42,
                ..Default::default()
            },
        };
        let mut record = BytesMut::new();
        encode_frame(&message, &mut record).unwrap();
        let record = record.freeze();
        let unit = LocalCqUnit {
            queue_offset: 0,
            commit_log_offset: 8,
            size: record.len() as i32,
            tags_code: 0,
        };
        let bounds = record.as_ptr() as usize..record.as_ptr() as usize + record.len();
        let (keys, uniq_key) = map_index_values(&unit, &record, Some(8), |timestamp, keys, uniq_key| {
            assert_eq!(timestamp, 42);
            let keys = keys.unwrap();
            let uniq_key = uniq_key.unwrap();
            assert!(bounds.contains(&(keys.as_ptr() as usize)));
            assert!(bounds.contains(&(uniq_key.as_ptr() as usize)));
            (keys.to_owned(), uniq_key.to_owned())
        })
        .unwrap();
        assert_eq!((keys.as_str(), uniq_key.as_str()), ("key-1 shared", "id-1"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn group_index_fields_match_owned_fields_in_one_shared_key_text() {
        let root = TempDir::new().unwrap();
        let (mut store, source, _) = populate(&root, 8).await;
        let units = source.read_units(TOPIC, 0, 0, 8).unwrap();
        let page_end = units
            .last()
            .map(|unit| unit.commit_log_offset + i64::from(unit.size))
            .unwrap();
        let mut owned_reader = source.open_reader(page_end);
        let mut index_reader = source.open_reader(page_end);
        let mut log = BytesMut::new();
        let mut index_log = BytesMut::new();
        let mut keys = LocalKeyText::new();
        for unit in &units {
            let owned = owned_reader.append(unit, &mut log).unwrap().unwrap();
            let indexed = index_reader
                .append_index(unit, &mut index_log, &mut keys)
                .unwrap()
                .unwrap();
            assert_eq!(indexed.unit, owned.unit);
            assert_eq!(indexed.store_timestamp, owned.store_timestamp);
            assert_eq!(indexed.keys(&keys), owned.keys.as_deref());
            assert_eq!(indexed.uniq_key(&keys), owned.uniq_key.as_deref());
        }
        assert_eq!(index_log.len(), log.len());
        assert!(!keys.is_empty());
        drop((owned_reader, index_reader));
        store.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_holds_one_view_until_the_last_record_of_its_page() {
        let root = TempDir::new().unwrap();
        let (mut store, source, _) = populate(&root, 12).await;
        let file = store.get_commit_log().last_mapped_file_for_testing().unwrap();
        let leases = || file.lifecycle_snapshot().active_leases;
        let idle = leases();
        let units = source.read_units(TOPIC, 0, 0, 12).unwrap();
        let end = |unit: &LocalCqUnit| unit.commit_log_offset + i64::from(unit.size);
        let mut log = BytesMut::new();

        let views = || file.get_mapped_byte_buffer_access_count_since_last_swap();
        let before = views();
        let mut held = Vec::new();
        let mut reader = source.open_reader(end(&units[7]));
        for unit in &units[..8] {
            assert!(reader.append(unit, &mut log).unwrap().is_some());
            held.push(leases() - idle);
        }
        drop(reader);
        // The first view shows that the file is mapped, the second one covers the rest of the page.
        assert_eq!(views() - before, 2);
        let one = held[0];
        assert!(one > 0);
        assert_eq!(held, [one, one, one, one, one, one, one, 0]);

        // A dropped reader releases a page that it did not finish.
        let mut reader = source.open_reader(end(&units[7]));
        assert!(reader.append(&units[0], &mut log).unwrap().is_some());
        assert_eq!(leases() - idle, one);
        drop(reader);
        assert_eq!(leases(), idle);

        // A caller that uses the source between two records passes zero.
        let mut reader = source.open_reader(0);
        for unit in &units[..3] {
            assert!(reader.append(unit, &mut log).unwrap().is_some());
            assert_eq!(leases(), idle);
        }

        // A view of the page does not vouch for units outside of it, before it, or cut short.
        let mut reader = source.open_reader(end(&units[7]));
        for index in [3, 4, 9, 2] {
            let start = log.len();
            let message = reader.append(&units[index], &mut log).unwrap().unwrap();
            let expected = source.read_message(&units[index]).unwrap().unwrap();
            assert_eq!(&log[start..], expected.bytes);
            assert_eq!(message.keys, expected.keys);
        }
        let mut wrong = units[4];
        wrong.size -= 1;
        assert!(reader.append(&wrong, &mut log).is_err());
        wrong.size = i32::try_from(source.log.get_max_offset()).unwrap();
        assert!(reader.append(&wrong, &mut log).unwrap().is_none());
        drop(reader);
        store.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshots_and_bounded_reads_do_not_create_or_overrun_queues() {
        let root = TempDir::new().unwrap();
        let (mut store, source, requests) = populate(&root, 5).await;
        assert!(source.read_units(TOPIC, 1, 0, 1).unwrap().is_empty());
        assert_eq!(source.offset_by_time(TOPIC, 1, 0), 0);
        assert_eq!(source.queue_range(TOPIC, 1), None);
        assert_eq!(
            source.queue_range(TOPIC, 0),
            Some(LocalQueueRange {
                min_offset: 0,
                max_offset: 5
            })
        );
        assert_eq!(source.offset_by_time(TOPIC, 0, requests[0].store_timestamp), 0);
        assert_eq!(source.offset_by_time(TOPIC, 0, requests[4].store_timestamp + 1), 5);
        for (from, count) in [(0, 0), (5, 1), (6, 10), (i64::MAX, usize::MAX)] {
            assert!(source.read_units(TOPIC, 0, from, count).unwrap().is_empty());
        }
        let units = source.read_units(TOPIC, 0, 2, 2).unwrap();
        assert_eq!(units.len(), 2);
        assert_eq!(units[0].queue_offset, 2);
        assert_eq!(units[1].queue_offset, 3);
        assert_eq!(source.read_units(TOPIC, 0, 4, 5).unwrap().len(), 1);
        let mut invalid = units[0];
        invalid.size -= 1;
        assert!(source.read_message(&invalid).is_err());
        let mut short_tail = source.read_units(TOPIC, 0, 4, 1).unwrap()[0];
        short_tail.size += 1;
        assert!(source.read_message(&short_tail).unwrap().is_none());
        short_tail.commit_log_offset = i64::MAX;
        assert!(source.read_message(&short_tail).is_err());
        store.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleted_commit_log_yields_a_gap_even_at_physical_offset_zero() {
        let root = TempDir::new().unwrap();
        let (mut store, source, _) = populate(&root, 32).await;
        let units = source.read_units(TOPIC, 0, 0, 32).unwrap();
        assert_eq!(units[0].commit_log_offset, 0);
        assert!(source.read_message(&units[0]).unwrap().is_some());
        store
            .get_commit_log()
            .cleanup_handle()
            .delete_expired_files_by_time_before(0, 0, 0, true, 1, None);
        assert_eq!(source.log.get_min_offset(), i64::from(FILE_SIZE));
        assert!(source.read_message(&units[0]).unwrap().is_none());
        assert!(source.read_message(&units[1]).unwrap().is_none());
        assert!(source.read_message(units.last().unwrap()).unwrap().is_some());
        store.shutdown().await;
    }
}
