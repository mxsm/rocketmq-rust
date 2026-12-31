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

//! Convert a verified object batch before the Broker applies its existing
//! tag, payload and response size checks.

use rocketmq_tieredstore::object_store::backend::{CloudObjectBackend, RequestContext};
use rocketmq_tieredstore::object_store::reader::{ObjectReader, QueueView, ReadError};

use super::{BoundaryType, StoreComponent, StoreError, StoreOperation, TieredGetMessageResult, TieredGetMessageStatus};

pub(super) fn read_error(error: ReadError) -> StoreError {
    let descriptor = match &error {
        ReadError::Corrupt => &rocketmq_error::STORAGE_STATE_CORRUPTED,
        ReadError::Timeout => &rocketmq_error::STORAGE_OPERATION_TIMED_OUT,
        ReadError::InvalidRange | ReadError::Restricted => &rocketmq_error::STORAGE_REQUEST_INVALID,
        ReadError::UnsupportedFormat => &rocketmq_error::STORAGE_OPERATION_UNSUPPORTED,
        ReadError::Backend(_) | ReadError::Metadata(_) | ReadError::Cancelled => &rocketmq_error::STORAGE_UNAVAILABLE,
    };
    StoreError::new(descriptor, StoreOperation::Read)
        .in_component(StoreComponent::TieredStore)
        .with_source(error)
}

pub(super) async fn fetch<B: CloudObjectBackend>(
    reader: &ObjectReader<B>,
    ctx: &RequestContext,
    view: &QueueView,
    offset: i64,
    count: usize,
    posix_min: impl FnOnce() -> Option<i64>,
) -> Result<Option<TieredGetMessageResult>, StoreError> {
    let cp = view.publication().checkpoint();
    let min_offset = cp.min_queue_offset as i64;
    let max_offset = cp.visible_queue_offset as i64;
    if min_offset >= max_offset {
        return Ok(None);
    }
    if offset >= max_offset {
        // A local tiered suffix may be newer than the asynchronous mirror.
        if posix_min().is_some() {
            return Ok(None);
        }
        return Ok(Some(TieredGetMessageResult {
            status: if offset == max_offset {
                TieredGetMessageStatus::OffsetOverflowOne
            } else {
                TieredGetMessageStatus::OffsetOverflowBadly
            },
            min_offset,
            max_offset,
            next_begin_offset: max_offset,
            messages: Vec::new(),
        }));
    }
    if offset < min_offset {
        if posix_min().is_some_and(|local| local <= offset) {
            return Ok(None);
        }
        return Ok(Some(TieredGetMessageResult {
            status: TieredGetMessageStatus::OffsetTooSmall,
            min_offset,
            max_offset,
            next_begin_offset: min_offset,
            messages: Vec::new(),
        }));
    }
    let messages = reader.read(ctx, view, offset as u64, count).await.map_err(read_error)?;
    if messages.is_empty() {
        return Err(read_error(ReadError::Corrupt));
    }
    Ok(Some(TieredGetMessageResult {
        status: TieredGetMessageStatus::Found,
        min_offset,
        max_offset,
        next_begin_offset: offset + messages.len() as i64,
        messages,
    }))
}

/// Offset for a store time, or `None` if the local tier must answer. It can
/// retain records from before the first object, as in [fetch].
pub(super) async fn offset_by_time<B: CloudObjectBackend>(
    reader: &ObjectReader<B>,
    ctx: &RequestContext,
    view: &QueueView,
    timestamp: i64,
    boundary: BoundaryType,
    posix_min: impl FnOnce() -> Option<i64>,
) -> Result<Option<i64>, StoreError> {
    let cp = view.publication().checkpoint();
    let (first, end) = (cp.min_queue_offset, cp.visible_queue_offset);
    if first == end {
        return Ok(None);
    }
    let offset = match boundary {
        BoundaryType::Lower => reader
            .offset_by_time(ctx, view, timestamp)
            .await
            .map(|n| n.unwrap_or(end)),
        BoundaryType::Upper => reader
            .last_offset_by_time(ctx, view, timestamp)
            .await
            .map(|n| n.unwrap_or(first)),
    }
    .map_err(read_error)?;
    if offset == first && posix_min().is_some_and(|local| local < first as i64) {
        return Ok(None);
    }
    Ok(Some(offset as i64))
}

#[cfg(test)]
mod tests {
    use cheetah_string::CheetahString;
    use rocketmq_tieredstore::codec::{JavaV1Codec, TieredRecordCodec};
    use rocketmq_tieredstore::object_store::backend::{Fault, MemoryObjectBackend, Operation};
    use rocketmq_tieredstore::object_store::fencing::{WriterId, WriterSession};
    use rocketmq_tieredstore::object_store::metadata::ObjectMetadataStore;
    use rocketmq_tieredstore::object_store::policy::{ScopeAction, ScopeRules, TieredDataScopePolicy};
    use rocketmq_tieredstore::object_store::reader::ReadCacheLimits;
    use rocketmq_tieredstore::object_store::upload::{ChunkConfig, ChunkUploader};
    use rocketmq_tieredstore::object_store::{DataScope, Digest, Profile, QueueCheckpointV1, QueueId};
    use rocketmq_tieredstore::{TieredReadErrorDisposition, TieredReadPolicy};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::Instant;

    use super::*;
    use crate::consume_queue::cq_ext_unit::CqExtUnit;
    use crate::filter::MessageFilter;
    use crate::tieredstore::{route_tiered_read, GetMessageResult, GetMessageStatus, TieredStoreDecorator};

    struct Tag(i64);
    impl MessageFilter for Tag {
        fn requires_commit_log_payload(&self) -> bool {
            false
        }
        fn is_matched_by_consume_queue(&self, code: Option<i64>, ext: Option<&CqExtUnit>) -> bool {
            assert!(ext.is_none());
            code == Some(self.0)
        }
        fn is_matched_by_commit_log(
            &self,
            body: Option<&[u8]>,
            _: Option<&HashMap<CheetahString, CheetahString>>,
        ) -> bool {
            assert!(body.is_none());
            true
        }
    }

    const LOG: &[u8] = include_bytes!("../../../rocketmq-tieredstore/tests/fixtures/java_v1/data/commit-log-a.bin");

    /// Offsets 800 to 803 of one queue.
    async fn published_orders() -> (
        ObjectMetadataStore<MemoryObjectBackend>,
        TieredDataScopePolicy,
        RequestContext,
        QueueId,
    ) {
        let cq = include_bytes!("../../../rocketmq-tieredstore/tests/fixtures/java_v1/data/consume-queue.bin");
        let ctx = RequestContext::new(Instant::now() + Duration::from_secs(10), 1, 1);
        let store = ObjectMetadataStore::new(MemoryObjectBackend::default()).unwrap();
        let policy = TieredDataScopePolicy::new("east", "broker-a");
        let queue = QueueId::new("east", "broker-a", 9, 2).unwrap();
        let cp = QueueCheckpointV1 {
            queue,
            profile: Profile::default(),
            coverage: None,
            policy_epoch: 1,
            policy_sha256: policy.descriptor().policy_sha256,
            writer_id: Digest::of(b"initial"),
            writer_epoch: 0,
            source_epoch: 1,
            previous: None,
            min_queue_offset: 800,
            visible_queue_offset: 800,
            source_commit_log_offset: 4_294_967_313,
            manifests: Vec::new(),
            index_generation: None,
            index_visible_queue_offset: 0,
            created_at_ms: 1,
        };
        let owner = WriterSession::acquire(&store, &ctx, WriterId::fresh(), &cp)
            .await
            .unwrap();
        let mut writer = ChunkUploader::open(&ctx, owner, "Orders", ChunkConfig::default())
            .await
            .unwrap();
        let mut cursor = 0;
        for raw in cq[..80].chunks_exact(20) {
            let unit = JavaV1Codec.decode_consume_queue(raw).unwrap();
            let end = cursor + unit.size as usize;
            writer.append(&ctx, &LOG[cursor..end], unit.tags_code).await.unwrap();
            cursor = end;
        }
        writer.flush(&ctx).await.unwrap();
        drop(writer);
        (store, policy, ctx, queue)
    }

    #[tokio::test]
    async fn object_pull_preserves_java_tags_and_enforces_archive_only_before_reading() {
        let (store, policy, ctx, queue) = published_orders().await;
        let reader = ObjectReader::new(store.clone(), policy, ReadCacheLimits::default());
        let view = reader.open(&ctx, queue, "Orders").await.unwrap().unwrap();
        for (tag, status, expected) in [
            (112_785, GetMessageStatus::Found, vec![800]),
            (42, GetMessageStatus::NoMatchedMessage, vec![]),
        ] {
            let batch = fetch(&reader, &ctx, &view, 800, 4, || None).await.unwrap().unwrap();
            let result = TieredStoreDecorator::to_store_get_message_result(batch, 800, 1024, Some(Arc::new(Tag(tag))));
            assert_eq!(result.status(), Some(status));
            assert_eq!(result.message_queue_offset(), expected.as_slice());
            assert_eq!(result.next_begin_offset(), 804);
            if !expected.is_empty() {
                assert_eq!(result.message_mapped_list()[0].get_buffer(), &LOG[..128]);
            }
        }
        let prefix = fetch(&reader, &ctx, &view, 799, 4, || None).await.unwrap().unwrap();
        assert_eq!(prefix.status, TieredGetMessageStatus::OffsetTooSmall);
        assert_eq!(prefix.next_begin_offset, 800);
        assert!(fetch(&reader, &ctx, &view, 799, 4, || Some(0)).await.unwrap().is_none());
        assert!(fetch(&reader, &ctx, &view, 804, 4, || Some(800))
            .await
            .unwrap()
            .is_none());
        for (offset, status) in [
            (804, GetMessageStatus::OffsetOverflowOne),
            (900, GetMessageStatus::OffsetOverflowBadly),
        ] {
            let batch = fetch(&reader, &ctx, &view, offset, 4, || None).await.unwrap().unwrap();
            let tiered = TieredStoreDecorator::to_store_get_message_result(batch, offset, 1024, None);
            let mut local = GetMessageResult::default();
            local.set_status(Some(GetMessageStatus::NoMatchedLogicQueue));
            let result = route_tiered_read(offset, local, Some(tiered)).result;
            assert_eq!(result.status(), Some(status));
            assert_eq!(result.next_begin_offset(), 804);
            assert_eq!((result.min_offset(), result.max_offset()), (800, 804));
        }
        drop(view);

        let rules = ScopeRules::from([("Orders".to_owned(), ScopeAction::ArchiveOnly)]);
        let restricted = TieredDataScopePolicy::from_scope("east", "broker-a", DataScope::RuleBased, rules).unwrap();
        let archive = ObjectReader::new(store.clone(), restricted, ReadCacheLimits::default());
        store
            .backend()
            .inject_for_key(Operation::Head, &queue.current_key(), Fault::TimeoutBefore);
        let Err(error) = archive.open(&ctx, queue, "Orders").await else {
            panic!("archive-only read was allowed")
        };
        assert_eq!(error, ReadError::Restricted);
        let denied = read_error(error);
        assert_eq!(
            TieredReadPolicy::classify_error(&denied, true),
            TieredReadErrorDisposition::Fatal
        );
        // The denied read never reached the provider, so the fault is still pending.
        assert!(matches!(
            reader.open(&ctx, queue, "Orders").await,
            Err(ReadError::Timeout)
        ));
    }

    #[tokio::test]
    async fn times_before_the_first_object_are_left_to_older_records_of_the_local_tier() {
        let (store, policy, ctx, queue) = published_orders().await;
        let reader = ObjectReader::new(store, policy, ReadCacheLimits::default());
        let view = reader.open(&ctx, queue, "Orders").await.unwrap().unwrap();
        let first = view.first_timestamp_ms().unwrap();
        for boundary in [BoundaryType::Lower, BoundaryType::Upper] {
            for (local, expected) in [(None, Some(800)), (Some(800), Some(800)), (Some(0), None)] {
                let found = offset_by_time(&reader, &ctx, &view, first - 1, boundary, || local).await;
                assert_eq!(found.unwrap(), expected, "{boundary:?} {local:?}");
            }
        }
        let later = offset_by_time(&reader, &ctx, &view, i64::MAX, BoundaryType::Lower, || Some(0)).await;
        assert_eq!(later.unwrap(), Some(804));
        let later = offset_by_time(&reader, &ctx, &view, i64::MAX, BoundaryType::Upper, || Some(0)).await;
        assert_eq!(later.unwrap(), Some(803));
    }
}
