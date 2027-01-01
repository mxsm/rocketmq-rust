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

//! The active file has the legacy segment layout, but its slot table stays
//! sparse: the heads live in memory until the publisher completes the file.
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use super::{corrupt, io};
use crate::file::index_file_segment::codec::decode_header;
use crate::file::index_file_segment::codec::decode_record_header;
use crate::file::index_file_segment::codec::decode_record_payload;
use crate::file::index_file_segment::codec::encode_header;
use crate::file::index_file_segment::codec::encode_record_ref_into;
use crate::file::index_file_segment::codec::item_base_position;
use crate::file::index_file_segment::codec::java_positive_hash;
use crate::file::index_file_segment::codec::key_hash;
use crate::file::index_file_segment::codec::slot_position;
use crate::file::index_file_segment::codec::topic_hash;
use crate::file::index_file_segment::codec::IndexRecordRef;
use crate::file::index_file_segment::codec::IndexSegmentHeader;
use crate::file::index_file_segment::codec::HEADER_SIZE;
use crate::file::index_file_segment::codec::ITEM_HEADER_SIZE;
use crate::{TieredIndexEntry, TieredStoreConfig};

const BLOCK_SLOTS: usize = 4096;

/// The head of each hash chain. A write to the sparse table would cost one
/// system call and one dirty page per key, because keys hash to random slots.
/// The records hold every link, so a restart can rebuild the table.
/// Uses 8 bytes per slot (40 MB with the defaults), allocated on first use.
pub(super) struct SlotTable {
    slots: usize,
    blocks: Vec<Option<Box<[u64]>>>,
}

impl SlotTable {
    fn new(slots: u32) -> Self {
        let slots = slots as usize;
        Self {
            slots,
            blocks: vec![None; slots.div_ceil(BLOCK_SLOTS)],
        }
    }

    /// Zero marks an empty slot.
    pub fn head(&self, slot: usize) -> u64 {
        let block = self.blocks.get(slot / BLOCK_SLOTS).and_then(Option::as_ref);
        block.map_or(0, |heads| heads[slot % BLOCK_SLOTS])
    }

    fn replace(&mut self, slot: usize, head: u64) -> u64 {
        let block = &mut self.blocks[slot / BLOCK_SLOTS];
        let heads = block.get_or_insert_with(|| vec![0; BLOCK_SLOTS].into_boxed_slice());
        std::mem::replace(&mut heads[slot % BLOCK_SLOTS], head)
    }

    /// The used parts of the table in file format, with their positions.
    pub fn encoded(&self) -> impl Iterator<Item = (u64, Vec<u8>)> + '_ {
        self.blocks.iter().enumerate().filter_map(|(index, block)| {
            let first = index * BLOCK_SLOTS;
            let heads = &block.as_ref()?[..BLOCK_SLOTS.min(self.slots - first)];
            let bytes = heads.iter().flat_map(|head| head.to_be_bytes()).collect();
            Some((slot_position(first) as u64, bytes))
        })
    }
}

pub(super) struct Builder {
    pub heads: SlotTable,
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
            heads: SlotTable::new(slots),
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

    /// Stage a group once. The on-disk header advances only after the records.
    pub fn append(&mut self, path: &Path, entries: &[TieredIndexEntry]) -> Result<usize, StoreError> {
        self.append_records(path, entries.iter().map(IndexRecordRef::from), entries.len())
    }

    pub(super) fn append_records<'a>(
        &mut self,
        path: &Path,
        records: impl Iterator<Item = IndexRecordRef<'a>>,
        capacity_hint: usize,
    ) -> Result<usize, StoreError> {
        let mut h = self.header.clone();
        let mut earliest = self.earliest;
        if h.item_count == 0 {
            std::fs::create_dir_all(path.parent().ok_or_else(corrupt)?).map_err(io)?;
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create(h.item_count == 0)
            .truncate(h.item_count == 0)
            .open(path)
            .map_err(io)?;
        if h.item_count == 0 {
            file.set_len(self.length).map_err(io)?;
        }
        let capacity = capacity_hint.min((h.max_index_items - h.item_count) as usize);
        let mut tail = BytesMut::with_capacity(capacity.saturating_mul(ITEM_HEADER_SIZE));
        let mut undo = Vec::with_capacity(capacity);
        // The entries of a group share their topic.
        let mut topic = ("", topic_hash(""));
        let mut records = records;
        loop {
            if h.item_count == h.max_index_items || h.occupied_slot_count == h.hash_slot_count {
                break;
            }
            let Some(record) = records.next() else {
                break;
            };
            if topic.0 != record.topic {
                topic = (record.topic, topic_hash(record.topic));
            }
            let hash_code = key_hash(topic.1, record.key);
            let slot = hash_code as usize % h.hash_slot_count as usize;
            let previous_offset = self.heads.replace(slot, self.length + tail.len() as u64);
            undo.push((slot, previous_offset));
            h.occupied_slot_count += u32::from(previous_offset == 0);
            if let Err(error) = encode_record_ref_into(
                StoreOperation::AppendDerived,
                &record,
                hash_code,
                previous_offset,
                h.begin_timestamp,
                &mut tail,
            ) {
                // A retry must not follow a link into its own incomplete batch.
                for (slot, previous) in undo.into_iter().rev() {
                    self.heads.replace(slot, previous);
                }
                file.set_len(self.length).map_err(io)?;
                write_at(&mut file, 0, &encode_header(&self.header)).map_err(io)?;
                return Err(error);
            }
            earliest = earliest.min(record.store_timestamp);
            h.end_timestamp = h.end_timestamp.max(record.store_timestamp);
            h.item_count += 1;
        }
        let count = h.item_count - self.header.item_count;
        if count == 0 {
            return Ok(0);
        }
        let written = write_at(&mut file, self.length, &tail)
            .and_then(|()| write_at(&mut file, 0, &encode_header(&h)))
            .map_err(io);
        if let Err(e) = written {
            // A retry must not follow a link into its own incomplete batch.
            for (slot, previous) in undo.into_iter().rev() {
                self.heads.replace(slot, previous);
            }
            file.set_len(self.length).map_err(io)?;
            write_at(&mut file, 0, &encode_header(&self.header)).map_err(io)?;
            return Err(e);
        }
        self.length += tail.len() as u64;
        self.earliest = earliest;
        self.header = h;
        Ok(count as usize)
    }

    /// Rebuild the slot table from the records and check every link. The table
    /// on disk can be missing or incomplete. Never trust a disk count for allocation.
    pub fn restore(path: &Path) -> Result<Option<Self>, StoreError> {
        let file = match File::open(path) {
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
        let mut file = BufReader::with_capacity(256 * 1024, file);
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
        let mut heads = SlotTable::new(header.hash_slot_count);
        let mut occupied = 0;
        let mut pos = base;
        let mut earliest = header.begin_timestamp;
        for _ in 0..header.item_count {
            let h = decode_record_header(StoreOperation::Load, &read(&mut file, ITEM_HEADER_SIZE)?)?;
            let payload = read(&mut file, h.topic_len + h.key_len)?;
            let record = decode_record_payload(StoreOperation::Load, h, &payload, header.begin_timestamp)?;
            let slot = record.hash_code as usize % header.hash_slot_count as usize;
            occupied += u32::from(record.previous_offset == 0);
            if record.previous_offset != heads.replace(slot, pos)
                || record.hash_code != java_positive_hash(&format!("{}#{}", record.entry.topic, record.entry.key))
                || !record.entry.in_time_range(0, header.end_timestamp)
            {
                return Err(corrupt());
            }
            earliest = earliest.min(record.entry.store_timestamp);
            pos += (ITEM_HEADER_SIZE + payload.len()) as u64;
        }
        if pos != length || occupied != header.occupied_slot_count {
            return Err(corrupt());
        }
        let now = Instant::now();
        Ok(Some(Self {
            heads,
            header,
            earliest,
            length,
            opened: now.checked_sub(age).unwrap_or(now),
        }))
    }
}

fn read(file: &mut impl Read, len: usize) -> Result<Bytes, StoreError> {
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

#[cfg(test)]
thread_local! {
    pub(super) static WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn write_at(file: &mut File, at: u64, data: &[u8]) -> std::io::Result<()> {
    #[cfg(test)]
    WRITES.set(WRITES.get() + 1);
    file.seek(SeekFrom::Start(at))?;
    file.write_all(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_table_allocates_used_blocks_and_never_writes_past_its_end() {
        let slots = BLOCK_SLOTS + 3;
        let mut table = SlotTable::new(slots as u32);
        assert_eq!(table.encoded().count(), 0);
        assert_eq!(table.replace(slots - 1, 7), 0);
        assert_eq!(table.replace(slots - 1, 9), 7);
        assert_eq!((table.head(slots - 1), table.head(0)), (9, 0));
        let written: Vec<_> = table.encoded().collect();
        let expected = [0u64, 0, 9].map(u64::to_be_bytes).concat();
        assert_eq!(written, [(slot_position(BLOCK_SLOTS) as u64, expected)]);
        assert_eq!(
            written[0].0 + written[0].1.len() as u64,
            item_base_position(slots) as u64
        );
        // Even the largest table only costs its block list until it is used.
        assert_eq!(SlotTable::new(u32::MAX).head(u32::MAX as usize - 1), 0);
    }
}
