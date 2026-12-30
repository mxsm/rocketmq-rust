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

//! Apache RocketMQ 5.5.1 IndexStoreFile layout. Slot width and the topic ID
//! dictionary are generation metadata and do not appear in the 28-byte header.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes};
use rocketmq_model::common::hasher::string_hasher::JavaStringHasher;

use super::{check_range, RecordCodecError as Error};

const BEGIN_MAGIC: u32 = 0xbcc5_0289;
const END_MAGIC: u32 = 0xbcc5_0285;
const HEADER: usize = 28;
const SLOT: usize = 8;
const PENDING: usize = 32;
const COMPACT: usize = 28;

pub struct IndexRecord<'a> {
    pub topic: &'a str,
    pub key: &'a str,
    pub queue_id: i32,
    pub offset: i64,
    pub size: i32,
    pub timestamp: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexItem {
    pub hash_code: i32,
    pub topic_id: i32,
    pub queue_id: i32,
    pub offset: i64,
    pub size: i32,
    pub time_diff: i32,
}

impl IndexItem {
    fn read(mut bytes: &[u8]) -> Self {
        Self {
            hash_code: bytes.get_i32(),
            topic_id: bytes.get_i32(),
            queue_id: bytes.get_i32(),
            offset: bytes.get_i64(),
            size: bytes.get_i32(),
            time_diff: bytes.get_i32(),
        }
    }

    fn write(&self, mut out: &mut [u8]) {
        out.put_i32(self.hash_code);
        out.put_i32(self.topic_id);
        out.put_i32(self.queue_id);
        out.put_i64(self.offset);
        out.put_i32(self.size);
        out.put_i32(self.time_diff);
    }
}

fn key_hash(topic: &str, key: &str) -> i32 {
    let prefix = JavaStringHasher::extend(JavaStringHasher::hash_str(topic), "#");
    JavaStringHasher::extend(prefix, key) & i32::MAX
}

fn time_diff(begin: i64, timestamp: i64) -> i32 {
    (timestamp.saturating_sub(begin) / 1000).clamp(0, i64::from(i32::MAX)) as i32
}

fn file_size(slots: u32, entries: u32, width: usize) -> Result<usize, Error> {
    let bytes = HEADER as u64 + u64::from(slots) * SLOT as u64 + u64::from(entries) * width as u64;
    if slots == 0 || bytes > i32::MAX as u64 {
        return Err(Error::Capacity);
    }
    Ok(bytes as usize)
}

fn topic_map(topics: &BTreeMap<String, i32>) -> Result<BTreeSet<i32>, Error> {
    let mut identifiers = BTreeSet::new();
    for (topic, id) in topics {
        if topic.trim().is_empty() || *id < 0 || !identifiers.insert(*id) {
            return Err(Error::InvalidIndex);
        }
    }
    Ok(identifiers)
}

/// Topic IDs are scoped to one file generation. Item zero in a pending
/// index is reserved. Compact indexes store newest-first ranges per slot.
#[derive(Debug)]
pub struct JavaIndex {
    begin: i64,
    end: i64,
    slots: u32,
    capacity: Option<u32>,
    topics: BTreeMap<String, i32>,
    items: Vec<IndexItem>,
}

impl JavaIndex {
    /// # Errors
    /// Rejects unrepresentable Java file dimensions and duplicate topic IDs.
    pub fn new(begin: i64, slots: u32, capacity: u32, topics: BTreeMap<String, i32>) -> Result<Self, Error> {
        file_size(slots, capacity, PENDING)?;
        topic_map(&topics)?;
        if begin < 0 || capacity < 2 {
            return Err(Error::InvalidIndex);
        }
        Ok(Self {
            begin,
            end: 0,
            slots,
            capacity: Some(capacity),
            topics,
            items: Vec::new(),
        })
    }

    /// Persist this dictionary alongside the file, never inside its Java bytes.
    pub fn topic_ids(&self) -> &BTreeMap<String, i32> {
        &self.topics
    }

    /// # Errors
    /// Rejects a missing topic, invalid location, full file or sealed compact index.
    pub fn push(&mut self, record: IndexRecord<'_>) -> Result<(), Error> {
        let capacity = self.capacity.ok_or(Error::InvalidIndex)?;
        if self.items.len() + 1 >= capacity as usize {
            return Err(Error::Capacity);
        }
        let topic_id = *self.topics.get(record.topic).ok_or(Error::MissingTopicId)?;
        check_range(record.offset, record.size)?;
        if record.queue_id < 0 || record.timestamp < 0 {
            return Err(Error::InvalidIndex);
        }
        self.items.try_reserve(1).map_err(|_| Error::Capacity)?;
        self.items.push(IndexItem {
            hash_code: key_hash(record.topic, record.key),
            topic_id,
            queue_id: record.queue_id,
            offset: record.offset,
            size: record.size,
            time_diff: time_diff(self.begin, record.timestamp),
        });
        self.end = self.end.max(record.timestamp);
        Ok(())
    }

    /// Returns newest-first candidates. Verify full keys against the frame
    /// before returning a message because Java stores only a 31-bit hash.
    pub fn query(&self, topic: &str, key: &str, begin: i64, end: i64) -> Vec<IndexItem> {
        let Some(id) = self.topics.get(topic) else {
            return Vec::new();
        };
        let hash = key_hash(topic, key);
        self.items
            .iter()
            .rev()
            .filter(|item| {
                let timestamp = self.begin.saturating_add(1000 * i64::from(item.time_diff));
                item.hash_code == hash && item.topic_id == *id && (begin..=end).contains(&timestamp)
            })
            .copied()
            .collect()
    }

    fn output(&self, size: usize, magic: u32) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size).map_err(|_| Error::Capacity)?;
        bytes.put_u32(magic);
        bytes.put_i64(self.begin);
        bytes.put_i64(self.end);
        bytes.put_u32(0); // occupied slots, filled in after building the table
        bytes.put_u32(self.items.len() as u32);
        bytes.resize(size, 0);
        Ok(bytes)
    }

    fn base(&self) -> usize {
        HEADER + SLOT * self.slots as usize
    }

    fn slot(&self, item: &IndexItem) -> usize {
        HEADER + SLOT * (item.hash_code as u32 % self.slots) as usize
    }

    /// # Errors
    /// Compact files cannot be reversed into the original global insertion order.
    pub fn encode_pending(&self) -> Result<Bytes, Error> {
        let capacity = self.capacity.ok_or(Error::InvalidIndex)?;
        let magic = if self.items.len() + 1 == capacity as usize {
            END_MAGIC
        } else {
            BEGIN_MAGIC
        };
        let mut bytes = self.output(file_size(self.slots, capacity, PENDING)?, magic)?;
        let mut occupied = 0_u32;
        for (i, item) in self.items.iter().enumerate() {
            let slot = self.slot(item);
            let previous = (&bytes[slot..]).get_u32();
            occupied += u32::from(previous == 0);
            let pos = self.base() + (i + 1) * PENDING;
            item.write(&mut bytes[pos..]);
            (&mut bytes[pos + COMPACT..]).put_u32(previous);
            (&mut bytes[slot..]).put_u32((i + 1) as u32);
        }
        (&mut bytes[20..]).put_u32(occupied);
        Ok(bytes.into())
    }

    /// # Errors
    /// Returns a capacity error if the output cannot fit a Java mapped file.
    pub fn encode_compact(&self) -> Result<Bytes, Error> {
        let size = file_size(self.slots, self.items.len() as u32, COMPACT)?;
        let mut bytes = self.output(size, END_MAGIC)?;
        // Count the bytes per slot, then advance a per-slot write cursor.
        for item in &self.items {
            let pos = self.slot(item) + 4;
            let len = (&bytes[pos..]).get_u32();
            (&mut bytes[pos..]).put_u32(len + COMPACT as u32);
        }
        let mut occupied = 0_u32;
        let mut pos = self.base();
        for slot in bytes[HEADER..self.base()].chunks_exact_mut(SLOT) {
            let len = (&slot[4..]).get_u32();
            occupied += u32::from(len > 0);
            // Start at the end of the range. Insertion order then fills it
            // backwards and leaves the exact start offset in the first word.
            pos += len as usize;
            (&mut slot[..]).put_u32(pos as u32);
        }
        for item in &self.items {
            let slot = self.slot(item);
            let pos = (&bytes[slot..]).get_u32() as usize - COMPACT;
            item.write(&mut bytes[pos..]);
            (&mut bytes[slot..]).put_u32(pos as u32);
        }
        (&mut bytes[20..]).put_u32(occupied);
        Ok(bytes.into())
    }

    /// # Errors
    /// Rejects damaged headers, slots, forward or cyclic links and unknown topic IDs.
    pub fn decode_pending(bytes: &[u8], slots: u32, topics: BTreeMap<String, i32>) -> Result<Self, Error> {
        Self::decode(bytes, slots, topics, false)
    }

    /// # Errors
    /// Rejects a malformed table, overlapping or missing ranges and unknown topic IDs.
    pub fn decode_compact(bytes: &[u8], slots: u32, topics: BTreeMap<String, i32>) -> Result<Self, Error> {
        Self::decode(bytes, slots, topics, true)
    }

    fn decode(bytes: &[u8], slots: u32, topics: BTreeMap<String, i32>, compact: bool) -> Result<Self, Error> {
        let base = file_size(slots, 0, COMPACT)?;
        if bytes.len() < base || bytes.len() > i32::MAX as usize {
            return Err(Error::InvalidIndex);
        }
        let mut header = &bytes[..HEADER];
        let magic = header.get_u32();
        let begin = header.get_i64();
        let end = header.get_i64();
        let occupied = header.get_u32();
        let count = header.get_u32() as usize;
        if begin < 0 || end < 0 || occupied > slots || occupied as usize > count {
            return Err(Error::InvalidIndex);
        }
        let table = &bytes[HEADER..base];
        let records = &bytes[base..];
        let capacity = if compact {
            if magic != END_MAGIC || !records.len().is_multiple_of(COMPACT) || records.len() / COMPACT != count {
                return Err(Error::InvalidIndex);
            }
            None
        } else {
            let capacity = records.len() / PENDING;
            let expected = if count.checked_add(1) == Some(capacity) {
                END_MAGIC
            } else {
                BEGIN_MAGIC
            };
            if magic != expected || !records.len().is_multiple_of(PENDING) || capacity < 2 || count >= capacity {
                return Err(Error::InvalidIndex);
            }
            Some(capacity as u32)
        };
        let ids = topic_map(&topics)?;
        let mut items = Vec::new();
        items.try_reserve_exact(count).map_err(|_| Error::Capacity)?;
        let mut used = 0_u32;
        if compact {
            let mut cursor = base;
            for (slot, mut row) in table.chunks_exact(SLOT).enumerate() {
                let start = row.get_u32() as usize;
                let size = row.get_u32() as usize;
                if start != cursor || !size.is_multiple_of(COMPACT) || size > bytes.len() - cursor {
                    return Err(Error::InvalidIndex);
                }
                used += u32::from(size > 0);
                cursor += size;
                for entry in bytes[start..cursor].rchunks_exact(COMPACT) {
                    let item = IndexItem::read(entry);
                    if (item.hash_code as u32 % slots) as usize != slot {
                        return Err(Error::InvalidIndex);
                    }
                    items.push(item);
                }
            }
            if cursor != bytes.len() {
                return Err(Error::InvalidIndex);
            }
        } else {
            // Reconstruct links from insertion order. Each head must point to
            // the previous item in that slot, so no graph traversal is needed.
            let mut heads = Vec::new();
            heads.try_reserve_exact(slots as usize).map_err(|_| Error::Capacity)?;
            heads.resize(slots as usize, 0_u32);
            for entry in records.chunks_exact(PENDING).skip(1).take(count) {
                let item = IndexItem::read(entry);
                let head = &mut heads[(item.hash_code as u32 % slots) as usize];
                if (&entry[COMPACT..]).get_u32() != *head {
                    return Err(Error::InvalidIndex);
                }
                used += u32::from(*head == 0);
                items.push(item);
                *head = items.len() as u32;
            }
            for (mut row, head) in table.chunks_exact(SLOT).zip(heads) {
                if row.get_u32() != head || row.get_u32() != 0 {
                    return Err(Error::InvalidIndex);
                }
            }
        }
        if used != occupied || items.len() != count {
            return Err(Error::InvalidIndex);
        }
        for item in &items {
            if item.hash_code < 0 || item.queue_id < 0 || item.time_diff < 0 || item.time_diff > time_diff(begin, end) {
                return Err(Error::InvalidIndex);
            }
            if !ids.contains(&item.topic_id) {
                return Err(Error::MissingTopicId);
            }
            check_range(item.offset, item.size)?;
        }
        Ok(Self {
            begin,
            end,
            slots,
            capacity,
            topics,
            items,
        })
    }
}
