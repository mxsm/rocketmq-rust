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

//! The Java index contains time in seconds and only a key hash. Verify both
//! against the exact message before accepting a query candidate.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use rocketmq_model::message::Properties;

use super::*;
use crate::codec::{IndexItem, JavaIndex};
use crate::object_store::upload::INDEX_SLOTS;

impl<B: CloudObjectBackend> ObjectReader<B> {
    async fn candidate(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        manifest: &ChunkManifestV1,
        item: IndexItem,
    ) -> Result<TieredMessage, ReadError> {
        let start = item.offset as u64;
        let end = start + item.size as u64;
        let chunk = manifest
            .chunks
            .iter()
            .find(|c| c.commit_log.start <= start && end <= c.commit_log.end)
            .ok_or(ReadError::Corrupt)?;
        let base = chunk.commit_log.start;
        let bytes = self
            .bytes(
                ctx,
                view,
                chunk.commit_log,
                &chunk.commit_log_pages,
                start - base..end - base,
            )
            .await?;
        let message = JavaV1Codec.decode_commit_log(&bytes).map_err(|_| ReadError::Corrupt)?;
        let offset = message.meta.queue_offset as u64;
        if message.meta.commit_log_offset != item.offset
            || message.meta.queue_id != item.queue_id
            || item.queue_id != view.publication.checkpoint().queue.queue_id as i32
            || message.topic != view.topic.as_ref()
            || !(chunk.consume_queue.start..chunk.consume_queue.end).contains(&offset)
        {
            return Err(ReadError::Corrupt);
        }
        let units = self.units(ctx, view, chunk, offset..offset + 1).await?;
        let unit = units.first().ok_or(ReadError::Corrupt)?;
        if unit.commit_log_offset != item.offset || unit.size != item.size {
            return Err(ReadError::Corrupt);
        }
        Ok(TieredMessage {
            queue_offset: message.meta.queue_offset,
            tags_code: unit.tags_code,
            bytes,
        })
    }

    /// Search published indexes newest first. A lagging index never makes an
    /// unindexed message visible to Query. A hash collision cannot match a key.
    ///
    /// # Errors
    /// Fails on damaged references or indexes, provider errors or access denial.
    pub async fn query(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        key: &str,
        time: RangeInclusive<i64>,
        limit: usize,
    ) -> Result<Vec<TieredMessage>, ReadError> {
        self.authorize(ctx, view)?;
        let cp = view.publication.checkpoint();
        let mut cursor = cp.index_visible_queue_offset;
        let mut result = Vec::new();
        if time.is_empty() || key.is_empty() || limit == 0 || cursor <= cp.min_queue_offset {
            return Ok(result);
        }
        let topic_id = i32::try_from(cp.queue.topic_id).map_err(|_| ReadError::Corrupt)?;
        while cursor > cp.min_queue_offset && result.len() < limit {
            let manifest = self.manifest(ctx, view, cursor - 1).await?;
            let first = manifest.chunks.first().ok_or(ReadError::Corrupt)?.consume_queue.start;
            let last = manifest.chunks.last().ok_or(ReadError::Corrupt)?.consume_queue.end;
            let object = cp
                .index_generation
                .filter(|r| r.start == first && r.end == last)
                .or(manifest.index);
            cursor = first;
            let Some(index) = object else {
                continue;
            };
            let raw = self.bytes(ctx, view, index, &[], 0..index.size).await?;
            let topics = BTreeMap::from([(view.topic.to_string(), topic_id)]);
            let file = JavaIndex::decode_compact(&raw, INDEX_SLOTS, topics).map_err(|_| ReadError::Corrupt)?;
            // Use the exact timestamp below. Java rounds time differences to
            // seconds and saturates at i32::MAX, so a prefilter could lose hits.
            for candidate in file.query(&view.topic, key, 0, i64::MAX) {
                let hit = self.candidate(ctx, view, &manifest, candidate).await?;
                if hit.queue_offset as u64 >= cp.index_visible_queue_offset {
                    continue;
                }
                let msg = JavaV1Codec
                    .decode_commit_log(&hit.bytes)
                    .map_err(|_| ReadError::Corrupt)?;
                let [keys, uniq] = Properties::get_all_from_text(msg.properties, ["KEYS", "UNIQ_KEY"]);
                if time.contains(&msg.meta.store_timestamp)
                    && (uniq == Some(key) || keys.is_some_and(|k| k.split_ascii_whitespace().any(|part| part == key)))
                {
                    result.push(hit);
                    if result.len() == limit {
                        break;
                    }
                }
            }
        }
        Ok(result)
    }

    /// Load the next manifest of a walk over the directory. The stack holds the
    /// references ahead, the next one last. Each page is read only once.
    async fn next_manifest(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        stack: &mut Vec<ObjectRef>,
        newest_first: bool,
    ) -> Result<Option<Arc<ChunkManifestV1>>, ReadError> {
        let checkpoint = view.publication.checkpoint();
        while let Some(entry) = stack.pop() {
            if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
                let page = bounded(ctx, async { Ok(self.store.page(ctx, checkpoint, entry).await?) }).await?;
                let mut children = page.children;
                if !newest_first {
                    children.reverse();
                }
                stack.extend(children);
                continue;
            }
            let range = entry.start..entry.end;
            let manifest = self
                .manifests
                .get(ctx, view.publication.digest(), range.clone(), async {
                    let manifest = self.store.read_leaf(ctx, checkpoint, entry).await?;
                    let weight = manifest.encode().map_err(|_| ReadError::Corrupt)?.len();
                    Ok((range, weight, manifest))
                })
                .await?;
            return Ok(Some(manifest));
        }
        Ok(None)
    }

    /// First visible queue offset with store time at least the supplied time.
    /// Use verified message timestamps rather than assuming wall time is monotonic.
    /// Chunks whose greatest store time is lower are skipped by their manifest.
    ///
    /// # Errors
    /// Fails on damage, provider errors or access denial as in [Self::read].
    pub async fn offset_by_time(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        timestamp_ms: i64,
    ) -> Result<Option<u64>, ReadError> {
        self.authorize(ctx, view)?;
        let cp = view.publication.checkpoint();
        let mut stack: Vec<_> = cp.manifests.iter().rev().copied().collect();
        while let Some(manifest) = self.next_manifest(ctx, view, &mut stack, false).await? {
            for chunk in &manifest.chunks {
                if greatest_time(chunk)? < timestamp_ms {
                    continue;
                }
                let end = chunk.consume_queue.end;
                let mut cursor = chunk.consume_queue.start.max(cp.min_queue_offset);
                while cursor < end {
                    let batch = self.read(ctx, view, cursor, (end - cursor) as usize).await?;
                    if batch.is_empty() {
                        return Err(ReadError::Corrupt);
                    }
                    for record in batch {
                        if store_time(&record)? >= timestamp_ms {
                            return Ok(Some(record.queue_offset as u64));
                        }
                        cursor += 1;
                    }
                }
            }
        }
        Ok(None)
    }

    /// Last visible offset at or before the requested time. A writer's clock
    /// can move backwards, so subtracting one from a lower bound is unsafe.
    /// Manifests have no smallest store time, so chunks with later records are
    /// read until one contains the answer.
    ///
    /// # Errors
    /// Fails on damage, provider errors or access denial as in [Self::read].
    pub async fn last_offset_by_time(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        timestamp_ms: i64,
    ) -> Result<Option<u64>, ReadError> {
        self.authorize(ctx, view)?;
        let cp = view.publication.checkpoint();
        let mut stack = cp.manifests.clone();
        while let Some(manifest) = self.next_manifest(ctx, view, &mut stack, true).await? {
            for chunk in manifest.chunks.iter().rev() {
                let first = chunk.consume_queue.start.max(cp.min_queue_offset);
                let mut end = chunk.consume_queue.end;
                if first < end && greatest_time(chunk)? <= timestamp_ms {
                    return Ok(Some(end - 1));
                }
                while end > first {
                    let start = end.saturating_sub(TIME_WINDOW).max(first);
                    let mut cursor = start;
                    let mut found = None;
                    // A read can return a byte-limited prefix of the requested window.
                    while cursor < end {
                        let batch = self.read(ctx, view, cursor, (end - cursor) as usize).await?;
                        if batch.is_empty() {
                            return Err(ReadError::Corrupt);
                        }
                        cursor += batch.len() as u64;
                        for record in batch.iter().rev() {
                            if store_time(record)? <= timestamp_ms {
                                found = Some(record.queue_offset as u64);
                                break;
                            }
                        }
                    }
                    if found.is_some() {
                        return Ok(found);
                    }
                    end = start;
                }
            }
        }
        Ok(None)
    }
}

/// Records per backward step of a lookup by time.
const TIME_WINDOW: u64 = 4096;

fn greatest_time(chunk: &ChunkV1) -> Result<i64, ReadError> {
    i64::try_from(chunk.last_timestamp_ms).map_err(|_| ReadError::Corrupt)
}

fn store_time(record: &TieredMessage) -> Result<i64, ReadError> {
    let message = JavaV1Codec
        .decode_commit_log(&record.bytes)
        .map_err(|_| ReadError::Corrupt)?;
    Ok(message.meta.store_timestamp)
}
