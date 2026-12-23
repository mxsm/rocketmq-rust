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

use bytes::Bytes;
use rocketmq_store_api::{StoreError, StoreOperation};

use super::{corrupt, io, Active, LocalIndex};
use crate::{error, TieredStoreProvider};

#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexObject {
    pub path: String,
    pub begin_timestamp: i64,
    pub end_timestamp: i64,
    pub entry_count: u32,
}

impl<P: TieredStoreProvider> LocalIndex<P> {
    /// Only recovery needs this comparison, and only if the last checkpoint
    /// and the leftover file have identical bounds and counts.
    pub(super) async fn already_published(&self, builder: &super::Builder) -> Result<bool, StoreError> {
        use tokio::io::AsyncReadExt;
        let Some(object) = self.metadata.index_objects().pop() else {
            return Ok(false);
        };
        let h = &builder.header;
        if object.begin_timestamp > builder.earliest
            || object.end_timestamp < h.end_timestamp
            || object.entry_count != h.item_count
        {
            return Ok(false);
        }
        let mut file = tokio::fs::File::open(&self.path).await.map_err(io)?;
        let len = file.metadata().await.map_err(io)?.len();
        let op = StoreOperation::Load;
        if self.provider.segment_size(op, object.path.clone()).await? != len {
            return Ok(false);
        }
        let mut buf = vec![0; 64 * 1024];
        let mut offset = 0;
        while offset < len {
            let n = file.read(&mut buf).await.map_err(io)?;
            if n == 0 || self.provider.read(op, object.path.clone(), offset, n).await?.as_ref() != &buf[..n] {
                return Ok(false);
            }
            offset += n as u64;
        }
        Ok(true)
    }

    /// Publish once per file. A failed checkpoint leaves the same object and
    /// the active file available for a retry, including after a lost acknowledgement.
    pub(super) async fn seal(&self, active: &mut Active) -> Result<(), StoreError> {
        let Some(builder) = &active.builder else { return Ok(()) };
        let op = StoreOperation::AppendDerived;
        if active.pending.is_none() {
            let h = &builder.header;
            let begin = builder.earliest;
            let mut end = h.end_timestamp;
            // Two full files can cover exactly the same millisecond. Widen only
            // the inclusive catalog upper bound to keep published paths immutable.
            for object in self.metadata.index_objects() {
                if object.begin_timestamp == begin && object.end_timestamp >= end {
                    end = object.end_timestamp.checked_add(1).ok_or_else(corrupt)?;
                }
            }
            let path = format!("index/{begin:020}-{end:020}");
            let bytes = Bytes::from(tokio::fs::read(&self.path).await.map_err(io)?);
            let length = bytes.len();
            let start = std::time::Instant::now();
            let result = self.provider.write(op, path.clone(), 0, bytes).await;
            self.metrics.record_provider_write(
                &path,
                result.as_ref().copied().unwrap_or_default() as u64,
                matches!(result, Ok(written) if written == length),
                start.elapsed().as_millis() as u64,
            );
            if result? != length {
                return Err(error::contract_error(&rocketmq_error::STORAGE_WRITE_FAILED, op));
            }
            self.provider.sync(op, path.clone()).await?;
            active.pending = Some(IndexObject {
                path,
                begin_timestamp: begin,
                end_timestamp: end,
                entry_count: h.item_count,
            });
        }
        self.metadata
            .publish_index(active.pending.as_ref().ok_or_else(corrupt)?)
            .await?;
        match tokio::fs::remove_file(&self.path).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(e)),
        }
        *active = Active::default();
        Ok(())
    }

    pub(crate) async fn seal_due(&self) -> Result<(), StoreError> {
        let mut active = self.active.lock().await;
        if active.pending.is_some()
            || active
                .builder
                .as_ref()
                .is_some_and(|b| b.due(self.config.index_seal_interval))
        {
            self.seal(&mut active).await?;
        }
        Ok(())
    }
}
