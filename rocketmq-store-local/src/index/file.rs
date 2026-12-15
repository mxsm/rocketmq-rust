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

//! Backend-neutral IndexFile put and query drivers.

use crate::index::codec::hash_slot_position;
use crate::index::codec::index_entry_position;
use crate::index::codec::IndexEntry;
use crate::index::codec::IndexSlot;
use crate::index::codec::INVALID_INDEX;

/// Immutable IndexFile state needed by the Local drivers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexFileSnapshot {
    pub hash_slot_num: usize,
    pub index_num: usize,
    pub index_count: i32,
    pub begin_timestamp: i64,
}

impl IndexFileSnapshot {
    pub const fn new(hash_slot_num: usize, index_num: usize, index_count: i32, begin_timestamp: i64) -> Self {
        Self {
            hash_slot_num,
            index_num,
            index_count,
            begin_timestamp,
        }
    }
}

/// Ordered header mutation emitted after a successful index write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexHeaderUpdate {
    SetBeginPhyOffset(i64),
    SetBeginTimestamp(i64),
    IncrementHashSlotCount,
    IncrementIndexCount,
    SetEndPhyOffset(i64),
    SetEndTimestamp(i64),
}

/// Result of one put-driver invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexEntryWriteResult {
    Written,
    Full,
    SlotUnavailable,
    LayoutOverflow,
}

/// Terminal condition of one query-driver invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexQueryStatus {
    Completed,
    SlotUnavailable,
    EntryUnavailable,
    LayoutOverflow,
}

/// Converts the shared Java string hash result into the non-negative IndexFile hash domain.
pub const fn normalize_index_key_hash(hash_code: i32) -> i32 {
    if hash_code == i32::MIN {
        0
    } else {
        hash_code.abs()
    }
}

/// Applies the legacy inclusive overlap predicate for an IndexFile time range.
pub const fn is_index_time_matched(file_begin: i64, file_end: i64, query_begin: i64, query_end: i64) -> bool {
    query_begin < file_begin && query_end > file_end
        || query_begin >= file_begin && query_begin <= file_end
        || query_end >= file_begin && query_end <= file_end
}

/// Owns capacity gating, chain-head normalization, entry encoding, and header update order.
pub fn drive_index_put<ReadSlot, WriteBytes, ApplyHeader>(
    snapshot: IndexFileSnapshot,
    key_hash: i32,
    physical_offset: i64,
    store_timestamp: i64,
    mut read_slot: ReadSlot,
    mut write_bytes: WriteBytes,
    mut apply_header: ApplyHeader,
) -> IndexEntryWriteResult
where
    ReadSlot: FnMut(usize) -> Option<[u8; 4]>,
    WriteBytes: FnMut(usize, &[u8]),
    ApplyHeader: FnMut(IndexHeaderUpdate),
{
    if snapshot.index_count >= snapshot.index_num as i32 {
        return IndexEntryWriteResult::Full;
    }
    if snapshot.hash_slot_num == 0 || snapshot.index_count < 0 {
        return IndexEntryWriteResult::LayoutOverflow;
    }

    let slot_index = key_hash as usize % snapshot.hash_slot_num;
    let Some(slot_position) = hash_slot_position(slot_index) else {
        return IndexEntryWriteResult::LayoutOverflow;
    };
    let Some(slot_bytes) = read_slot(slot_position) else {
        return IndexEntryWriteResult::SlotUnavailable;
    };
    let Some(IndexSlot(mut previous_index)) = IndexSlot::decode(&slot_bytes) else {
        return IndexEntryWriteResult::SlotUnavailable;
    };
    if previous_index <= INVALID_INDEX || previous_index > snapshot.index_count {
        previous_index = INVALID_INDEX;
    }

    let time_diff = index_time_diff_seconds(snapshot.begin_timestamp, store_timestamp);
    let Some(entry_position) = index_entry_position(snapshot.hash_slot_num, snapshot.index_count as usize) else {
        return IndexEntryWriteResult::LayoutOverflow;
    };

    let entry = IndexEntry::new(key_hash, physical_offset, time_diff, previous_index).encode();
    write_bytes(entry_position, &entry);
    let slot = IndexSlot(snapshot.index_count).encode();
    write_bytes(slot_position, &slot);

    if snapshot.index_count <= 1 {
        apply_header(IndexHeaderUpdate::SetBeginPhyOffset(physical_offset));
        apply_header(IndexHeaderUpdate::SetBeginTimestamp(store_timestamp));
    }
    if previous_index == INVALID_INDEX {
        apply_header(IndexHeaderUpdate::IncrementHashSlotCount);
    }
    apply_header(IndexHeaderUpdate::IncrementIndexCount);
    apply_header(IndexHeaderUpdate::SetEndPhyOffset(physical_offset));
    apply_header(IndexHeaderUpdate::SetEndTimestamp(store_timestamp));
    IndexEntryWriteResult::Written
}

/// Owns slot lookup, collision-chain traversal, time filtering, and result limiting.
pub fn query_index_offsets<ReadSlot, ReadEntry>(
    snapshot: IndexFileSnapshot,
    key_hash: i32,
    max_num: usize,
    begin: i64,
    end: i64,
    physical_offsets: &mut Vec<i64>,
    mut read_slot: ReadSlot,
    mut read_entry: ReadEntry,
) -> IndexQueryStatus
where
    ReadSlot: FnMut(usize) -> Option<[u8; 4]>,
    ReadEntry: FnMut(usize) -> Option<[u8; 20]>,
{
    if snapshot.hash_slot_num == 0 {
        return IndexQueryStatus::LayoutOverflow;
    }

    let slot_index = key_hash as usize % snapshot.hash_slot_num;
    let Some(slot_position) = hash_slot_position(slot_index) else {
        return IndexQueryStatus::LayoutOverflow;
    };
    let Some(slot_bytes) = read_slot(slot_position) else {
        return IndexQueryStatus::SlotUnavailable;
    };
    let Some(IndexSlot(slot_value)) = IndexSlot::decode(&slot_bytes) else {
        return IndexQueryStatus::SlotUnavailable;
    };
    if slot_value <= INVALID_INDEX || slot_value > snapshot.index_count || snapshot.index_count <= 1 {
        return IndexQueryStatus::Completed;
    }

    let mut next_index_to_read = slot_value;
    while physical_offsets.len() < max_num {
        let Some(entry_position) = index_entry_position(snapshot.hash_slot_num, next_index_to_read as usize) else {
            return IndexQueryStatus::LayoutOverflow;
        };
        let Some(entry_bytes) = read_entry(entry_position) else {
            return IndexQueryStatus::EntryUnavailable;
        };
        let Some(entry) = IndexEntry::decode(&entry_bytes) else {
            return IndexQueryStatus::EntryUnavailable;
        };
        if entry.time_diff < 0 {
            break;
        }

        let time_read = snapshot.begin_timestamp + entry.time_diff as i64 * 1000;
        if key_hash == entry.key_hash && (time_read >= begin && time_read <= end) {
            physical_offsets.push(entry.physical_offset);
        }
        if entry.previous_index <= INVALID_INDEX
            || entry.previous_index > snapshot.index_count
            || entry.previous_index == next_index_to_read
            || time_read < begin
        {
            break;
        }
        next_index_to_read = entry.previous_index;
    }
    IndexQueryStatus::Completed
}

/// What [`repair_slots_after_cut`] changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexSlotRepair {
    /// Slots given a new value.
    pub slots: usize,
    /// Of those, the slots that point at a kept entry again. The others are empty now.
    pub reattached: usize,
    /// Kept entries read to find them.
    pub entries_read: usize,
}

/// Points every slot in `slots` at the newest entry below `kept_count` that hashes to it, or empties
/// it when there is none.
///
/// This restores the slots of an index file that is cut back to `kept_count` entries: each put
/// points the slot of its key at the new entry, so after the puts of entries `1..kept_count` a slot
/// holds the newest of them that hashes to it. `key_hash_at` reads the key hash of one kept entry.
/// The entries are read from the newest down, and reading stops once every slot has its entry.
///
/// `set_slot` receives each slot with its new value, after every entry needed has been read.
/// Returns `None`, before any `set_slot` call, when `hash_slot_num` is zero or an entry cannot be
/// read. Slots outside the table are ignored.
pub fn repair_slots_after_cut<KeyHashAt, SetSlot>(
    slots: &[usize],
    hash_slot_num: usize,
    kept_count: i32,
    mut key_hash_at: KeyHashAt,
    mut set_slot: SetSlot,
) -> Option<IndexSlotRepair>
where
    KeyHashAt: FnMut(i32) -> Option<i32>,
    SetSlot: FnMut(usize, i32),
{
    if hash_slot_num == 0 {
        return None;
    }
    fn take(pending: &mut [u64], slot: usize) -> bool {
        let (word, bit) = (slot / 64, 1_u64 << (slot % 64));
        let was_pending = pending[word] & bit != 0;
        pending[word] &= !bit;
        was_pending
    }
    let mut pending = vec![0_u64; hash_slot_num.div_ceil(64)];
    let mut remaining = 0_usize;
    for &slot in slots.iter().filter(|slot| **slot < hash_slot_num) {
        let (word, bit) = (slot / 64, 1_u64 << (slot % 64));
        if pending[word] & bit == 0 {
            pending[word] |= bit;
            remaining += 1;
        }
    }

    let mut repaired = Vec::with_capacity(remaining);
    let mut entries_read = 0;
    let mut index = kept_count.saturating_sub(1);
    while remaining > 0 && index > INVALID_INDEX {
        let key_hash = key_hash_at(index)?;
        entries_read += 1;
        // The slot of a key, computed as the put driver does.
        let slot = key_hash as usize % hash_slot_num;
        if take(&mut pending, slot) {
            repaired.push((slot, index));
            remaining -= 1;
        }
        index -= 1;
    }
    let reattached = repaired.len();
    for &slot in slots.iter().filter(|slot| **slot < hash_slot_num) {
        if take(&mut pending, slot) {
            repaired.push((slot, INVALID_INDEX));
        }
    }

    let repair = IndexSlotRepair {
        slots: repaired.len(),
        reattached,
        entries_read,
    };
    for (slot, value) in repaired {
        set_slot(slot, value);
    }
    Some(repair)
}

fn index_time_diff_seconds(begin_timestamp: i64, store_timestamp: i64) -> i32 {
    if begin_timestamp <= 0 {
        return 0;
    }
    ((store_timestamp - begin_timestamp) / 1000).clamp(0, i32::MAX as i64) as i32
}
