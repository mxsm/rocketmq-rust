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

//! The active file has exactly the legacy segment layout, including its sparse slot table.
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use super::{corrupt, io};
use crate::file::index_file_segment::codec::*;
use crate::{TieredIndexEntry, TieredStoreConfig};

pub(super) struct Builder {
    pub header: IndexSegmentHeader,
    // The first record sets the codec's time base. Other queues can arrive
    // earlier, so the catalog lower bound is independent of that base.
    pub earliest: i64,
    length: u64,
    opened: Instant,
}

impl Builder {
    pub fn new(config: &TieredStoreConfig, begin: i64) -> Self {
        let slots = config.index_file_max_hash_slot_num.max(1);
        Self {
            header: IndexSegmentHeader {
                begin_timestamp: begin,
                end_timestamp: begin,
                occupied_slot_count: 0,
                item_count: 0,
                hash_slot_count: slots,
                max_index_items: config.index_file_max_index_num.max(1),
            },
            earliest: begin,
            length: item_base_position(slots as usize) as u64,
            opened: Instant::now(),
        }
    }

    pub fn due(&self, interval: Duration) -> bool {
        self.header.item_count >= self.header.max_index_items
            || self.header.occupied_slot_count >= self.header.hash_slot_count
            || self.opened.elapsed() >= interval
    }

    /// Stage a group once. The on-disk header advances only after the payload and slot heads.
    pub fn append(&mut self, path: &Path, entries: &[TieredIndexEntry]) -> Result<usize, StoreError> {
        let mut h = self.header.clone();
        let mut earliest = self.earliest;
        if h.item_count == 0 {
            std::fs::create_dir_all(path.parent().ok_or_else(corrupt)?).map_err(io)?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(h.item_count == 0)
            .truncate(h.item_count == 0)
            .open(path)
            .map_err(io)?;
        if h.item_count == 0 {
            file.set_len(self.length).map_err(io)?;
        }
        let mut tail = Vec::new();
        let mut heads = HashMap::new();
        let mut hash_input = String::new();
        for entry in entries {
            if h.item_count == h.max_index_items || h.occupied_slot_count == h.hash_slot_count {
                break;
            }
            hash_input.clear();
            hash_input.push_str(&entry.topic);
            hash_input.push('#');
            hash_input.push_str(&entry.key);
            let hash_code = java_positive_hash(&hash_input);
            let slot = slot_position(hash_code as usize % h.hash_slot_count as usize) as u64;
            let previous_offset = match heads.get(&slot) {
                Some(&(_, previous)) => previous,
                None => read_head(&mut file, slot)?,
            };
            let next = self.length + tail.len() as u64;
            heads.entry(slot).or_insert((previous_offset, next)).1 = next;
            if previous_offset == 0 {
                h.occupied_slot_count += 1;
            }
            let record = IndexRecord {
                entry: entry.clone(),
                hash_code,
                previous_offset,
            };
            tail.extend_from_slice(&encode_record(
                StoreOperation::AppendDerived,
                &record,
                h.begin_timestamp,
            )?);
            earliest = earliest.min(entry.store_timestamp);
            h.end_timestamp = h.end_timestamp.max(entry.store_timestamp);
            h.item_count += 1;
        }
        let count = h.item_count - self.header.item_count;
        if count == 0 {
            return Ok(0);
        }
        let write = |file: &mut File| -> std::io::Result<()> {
            write_at(file, self.length, &tail)?;
            for (&position, &(_, next)) in &heads {
                write_at(file, position, &next.to_be_bytes())?;
            }
            write_at(file, 0, &encode_header(&h))
        };
        if let Err(e) = write(&mut file) {
            // A retry must not follow a link into its own incomplete batch.
            for (position, (old, _)) in heads {
                write_at(&mut file, position, &old.to_be_bytes()).map_err(io)?;
            }
            file.set_len(self.length).map_err(io)?;
            write_at(&mut file, 0, &encode_header(&self.header)).map_err(io)?;
            return Err(io(e));
        }
        self.length += tail.len() as u64;
        self.earliest = earliest;
        self.header = h;
        Ok(count as usize)
    }

    /// Check every link against the record stream. A short write can leave a valid
    /// header and break only one slot. Never trust a disk count for allocation.
    pub fn restore(path: &Path) -> Result<Option<Self>, StoreError> {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io(e)),
        };
        let info = file.metadata().map_err(io)?;
        let age = info
            .created()
            .or_else(|_| info.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .unwrap_or_default();
        let length = info.len();
        let header = decode_header(StoreOperation::Load, &read(&mut file, HEADER_SIZE)?)?;
        let base = item_base_position(header.hash_slot_count as usize) as u64;
        if header.item_count == 0
            || header.item_count > header.max_index_items
            || header.begin_timestamp > header.end_timestamp
            || base + u64::from(header.item_count) * ITEM_HEADER_SIZE as u64 > length
        {
            return Err(corrupt());
        }
        file.seek(SeekFrom::Start(base)).map_err(io)?;
        let mut heads = HashMap::new();
        let mut pos = base;
        let mut earliest = header.begin_timestamp;
        for _ in 0..header.item_count {
            let h = decode_record_header(StoreOperation::Load, &read(&mut file, ITEM_HEADER_SIZE)?)?;
            let payload = read(&mut file, h.topic_len + h.key_len)?;
            let record = decode_record_payload(StoreOperation::Load, h, &payload, header.begin_timestamp)?;
            let slot = slot_position(record.hash_code as usize % header.hash_slot_count as usize) as u64;
            if record.previous_offset != heads.insert(slot, pos).unwrap_or_default()
                || record.hash_code != java_positive_hash(&format!("{}#{}", record.entry.topic, record.entry.key))
                || !record.entry.in_time_range(0, header.end_timestamp)
            {
                return Err(corrupt());
            }
            earliest = earliest.min(record.entry.store_timestamp);
            pos += (ITEM_HEADER_SIZE + payload.len()) as u64;
        }
        if pos != length || heads.len() != header.occupied_slot_count as usize {
            return Err(corrupt());
        }
        for (slot, head) in heads {
            if read_head(&mut file, slot)? != head {
                return Err(corrupt());
            }
        }
        let now = Instant::now();
        Ok(Some(Self {
            header,
            earliest,
            length,
            opened: now.checked_sub(age).unwrap_or(now),
        }))
    }
}

fn read(file: &mut File, len: usize) -> Result<Bytes, StoreError> {
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            io(e)
        }
    })?;
    Ok(Bytes::from(bytes))
}

fn read_head(file: &mut File, at: u64) -> Result<u64, StoreError> {
    file.seek(SeekFrom::Start(at)).map_err(io)?;
    let mut bytes = [0; SLOT_SIZE];
    file.read_exact(&mut bytes).map_err(io)?;
    Ok(u64::from_be_bytes(bytes))
}

fn write_at(file: &mut File, at: u64, data: &[u8]) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(at))?;
    file.write_all(data)
}
