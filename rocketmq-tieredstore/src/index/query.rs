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

use std::io::SeekFrom;

use bytes::{Buf, Bytes};
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::builder::SlotTable;
use super::{corrupt, io, LocalIndex};
use crate::file::index_file_segment::codec::*;
use crate::{error, TieredIndexEntry, TieredStoreProvider};

pub(super) struct Lookup<'a> {
    pub topic: &'a str,
    pub key: &'a str,
    pub limit: usize,
    pub begin: i64,
    pub end: i64,
}

enum Segment<'a> {
    Local(tokio::fs::File),
    Sealed(&'a str),
}

impl<P: TieredStoreProvider> LocalIndex<P> {
    pub(super) async fn lookup(&self, query: &Lookup<'_>) -> Result<Vec<TieredIndexEntry>, StoreError> {
        let mut hits = Vec::new();
        let active = self.active.lock().await;
        let objects = self.metadata.index_objects();
        if let Some(builder) = &active.builder {
            let file = tokio::fs::File::open(&self.path).await.map_err(io)?;
            self.find(Segment::Local(file), Some(&builder.heads), query, &mut hits)
                .await?;
        }
        // An open file outlives its publication. Its object is in the catalog
        // before the file leaves this list, so no record can be missed.
        let mut sealed = Vec::with_capacity(active.sealed.len());
        for file in active.sealed.iter().rev().filter(|file| !file.listed_in(&objects)) {
            sealed.push((tokio::fs::File::open(&file.path).await.map_err(io)?, file.heads()));
        }
        drop(active);
        for (file, heads) in sealed {
            if hits.len() >= query.limit {
                break;
            }
            self.find(Segment::Local(file), heads.as_deref(), query, &mut hits)
                .await?;
        }
        for object in objects.iter().rev() {
            if hits.len() >= query.limit {
                break;
            }
            if object.end_timestamp >= query.begin && object.begin_timestamp <= query.end {
                self.find(Segment::Sealed(&object.path), None, query, &mut hits).await?;
            }
        }
        normalize_entries(&mut hits);
        Ok(hits)
    }

    async fn find(
        &self,
        mut segment: Segment<'_>,
        heads: Option<&SlotTable>,
        query: &Lookup<'_>,
        hits: &mut Vec<TieredIndexEntry>,
    ) -> Result<(), StoreError> {
        let op = StoreOperation::Read;
        let header = decode_header(op, &self.read(&mut segment, 0, HEADER_SIZE).await?)?;
        // The catalog bound covers signed time deltas from different queues.
        if header.end_timestamp < query.begin {
            return Ok(());
        }
        let hash = java_positive_hash(&format!("{}#{}", query.topic, query.key));
        let slot = hash as usize % header.hash_slot_count as usize;
        let mut position = match heads {
            Some(heads) => heads.head(slot),
            None => {
                let at = slot_position(slot) as u64;
                self.read(&mut segment, at, SLOT_SIZE).await?.get_u64()
            }
        };
        let started = std::time::Instant::now();
        while position > 0 && hits.len() < query.limit {
            if started.elapsed() >= self.config.remote_read_timeout {
                return Err(error::contract_error(&rocketmq_error::STORAGE_OPERATION_TIMED_OUT, op));
            }
            if position < item_base_position(header.hash_slot_count as usize) as u64 {
                return Err(corrupt());
            }
            let h = decode_record_header(op, &self.read(&mut segment, position, ITEM_HEADER_SIZE).await?)?;
            let previous = h.previous_offset;
            if previous >= position {
                return Err(corrupt());
            }
            if h.hash_code == hash {
                let offset = position.checked_add(ITEM_HEADER_SIZE as u64).ok_or_else(corrupt)?;
                let data = self.read(&mut segment, offset, h.topic_len + h.key_len).await?;
                let entry = decode_record_payload(op, h, &data, header.begin_timestamp)?.entry;
                if entry.topic == query.topic
                    && entry.key == query.key
                    && entry.in_time_range(query.begin, query.end)
                    && !hits.contains(&entry)
                {
                    hits.push(entry);
                }
            }
            position = previous;
        }
        Ok(())
    }

    async fn read(&self, segment: &mut Segment<'_>, offset: u64, size: usize) -> Result<Bytes, StoreError> {
        match segment {
            Segment::Local(file) => {
                file.seek(SeekFrom::Start(offset)).await.map_err(io)?;
                let mut buf = vec![0; size];
                file.read_exact(&mut buf).await.map_err(io)?;
                Ok(Bytes::from(buf))
            }
            Segment::Sealed(path) => {
                let start = std::time::Instant::now();
                let data = self
                    .provider
                    .read(StoreOperation::Read, (*path).to_owned(), offset, size)
                    .await;
                self.metrics.record_provider_read(
                    path,
                    data.as_ref().map_or(0, |b| b.len()) as u64,
                    data.as_ref().is_ok_and(|b| b.len() == size),
                    start.elapsed().as_millis() as u64,
                );
                let bytes = data?;
                if bytes.len() != size {
                    return Err(corrupt());
                }
                Ok(bytes)
            }
        }
    }
}
