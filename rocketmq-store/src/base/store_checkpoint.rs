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

use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::utils::store_util::ensure_dir_ok;
use memmap2::MmapMut;
use rocketmq_store_local::index::codec::IndexFlushPoint;
use rocketmq_store_local::index::codec::INDEX_FLUSH_POINT_SIZE;
use tracing::info;

use crate::log_file::mapped_file::default_mapped_file_impl::OS_PAGE_SIZE;

/// Position of the index flush point record in the checkpoint page.
///
/// Java 5.5.0 and older Rust versions read and write only the first 48 bytes, so they keep the
/// record and ignore it.
const INDEX_FLUSH_POINT_POSITION: usize = 48;

pub struct StoreCheckpoint {
    file: File,
    mmap: parking_lot::Mutex<MmapMut>,
    physic_msg_timestamp: AtomicU64,
    logics_msg_timestamp: AtomicU64,
    index_msg_timestamp: AtomicU64,
    master_flushed_offset: AtomicU64,
    confirm_phy_offset: AtomicU64,
    index_safe_phy_offset: AtomicU64,
    index_flush_point: parking_lot::Mutex<Option<IndexFlushPoint>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoreCheckpointSnapshot {
    pub(crate) master_flushed_offset: u64,
    pub(crate) confirm_phy_offset: u64,
    pub(crate) index_safe_phy_offset: u64,
}

impl StoreCheckpoint {
    #[inline]
    pub fn new<P: AsRef<Path>>(path: P) -> std::io::Result<Self> {
        let checkpoint_path = path.as_ref();
        let checkpoint_dir = checkpoint_path
            .parent()
            .and_then(|parent| parent.to_str())
            .ok_or_else(|| {
                invalid_checkpoint_error(format!("checkpoint path is invalid: {}", checkpoint_path.display()))
            })?;
        ensure_dir_ok(checkpoint_dir);

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(checkpoint_path)?;
        file.set_len(OS_PAGE_SIZE)?;
        // SAFETY: the file is sized to one page before mapping, remains owned
        // by StoreCheckpoint, and is never resized while the mapping is live.
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        if file.metadata()?.len() > 0 {
            let physic_msg_timestamp = read_checkpoint_u64(&mmap, 0, "physicMsgTimestamp")?;
            let logics_msg_timestamp = read_checkpoint_u64(&mmap, 8, "logicsMsgTimestamp")?;
            let index_msg_timestamp = read_checkpoint_u64(&mmap, 16, "indexMsgTimestamp")?;
            let master_flushed_offset = read_checkpoint_u64(&mmap, 24, "masterFlushedOffset")?;
            let confirm_phy_offset = read_checkpoint_u64(&mmap, 32, "confirmPhyOffset")?;
            let index_safe_phy_offset = read_checkpoint_u64(&mmap, 40, "indexSafePhyOffset")?;
            let index_flush_point = mmap
                .get(INDEX_FLUSH_POINT_POSITION..INDEX_FLUSH_POINT_POSITION + INDEX_FLUSH_POINT_SIZE)
                .and_then(IndexFlushPoint::decode);

            info!("store checkpoint file exists, {}", checkpoint_path.display());
            info!("physicMsgTimestamp: {}", physic_msg_timestamp);
            info!("logicsMsgTimestamp: {}", logics_msg_timestamp);
            info!("indexMsgTimestamp: {}", index_msg_timestamp);
            info!("masterFlushedOffset: {}", master_flushed_offset);
            info!("confirmPhyOffset: {}", confirm_phy_offset);
            info!("indexSafePhyOffset: {}", index_safe_phy_offset);
            info!("indexFlushPoint: {:?}", index_flush_point);

            Ok(Self {
                file,
                mmap: parking_lot::Mutex::new(mmap),
                physic_msg_timestamp: AtomicU64::new(physic_msg_timestamp),
                logics_msg_timestamp: AtomicU64::new(logics_msg_timestamp),
                index_msg_timestamp: AtomicU64::new(index_msg_timestamp),
                master_flushed_offset: AtomicU64::new(master_flushed_offset),
                confirm_phy_offset: AtomicU64::new(confirm_phy_offset),
                index_safe_phy_offset: AtomicU64::new(index_safe_phy_offset),
                index_flush_point: parking_lot::Mutex::new(index_flush_point),
            })
        } else {
            //info!("store checkpoint file not exists, {}", path.as_ref());
            Ok(Self {
                file,
                mmap: parking_lot::Mutex::new(mmap),
                physic_msg_timestamp: AtomicU64::new(0),
                logics_msg_timestamp: AtomicU64::new(0),
                index_msg_timestamp: AtomicU64::new(0),
                master_flushed_offset: AtomicU64::new(0),
                confirm_phy_offset: AtomicU64::new(0),
                index_safe_phy_offset: AtomicU64::new(0),
                index_flush_point: parking_lot::Mutex::new(None),
            })
        }
    }

    pub(crate) fn read_snapshot(path: impl AsRef<Path>) -> std::io::Result<StoreCheckpointSnapshot> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        let mut bytes = [0_u8; 48];
        file.read_exact(&mut bytes)?;
        Ok(StoreCheckpointSnapshot {
            master_flushed_offset: read_checkpoint_u64(&bytes, 24, "masterFlushedOffset")?,
            confirm_phy_offset: read_checkpoint_u64(&bytes, 32, "confirmPhyOffset")?,
            index_safe_phy_offset: read_checkpoint_u64(&bytes, 40, "indexSafePhyOffset")?,
        })
    }

    #[inline]
    pub fn flush(&self) -> std::io::Result<()> {
        let mut mmap = self.mmap.lock();
        mmap[0..8].copy_from_slice(&self.physic_msg_timestamp.load(Ordering::Relaxed).to_be_bytes());
        mmap[8..16].copy_from_slice(&self.logics_msg_timestamp.load(Ordering::Relaxed).to_be_bytes());
        mmap[16..24].copy_from_slice(&self.index_msg_timestamp.load(Ordering::Relaxed).to_be_bytes());
        mmap[24..32].copy_from_slice(&self.master_flushed_offset.load(Ordering::Relaxed).to_be_bytes());
        mmap[32..40].copy_from_slice(&self.confirm_phy_offset.load(Ordering::Relaxed).to_be_bytes());
        mmap[40..48].copy_from_slice(&self.index_safe_phy_offset.load(Ordering::Relaxed).to_be_bytes());
        // Without a record the bytes stay as they are, so a record this version cannot read survives.
        if let Some(index_flush_point) = *self.index_flush_point.lock() {
            mmap[INDEX_FLUSH_POINT_POSITION..INDEX_FLUSH_POINT_POSITION + INDEX_FLUSH_POINT_SIZE]
                .copy_from_slice(&index_flush_point.encode());
        }
        mmap.flush()?;
        Ok(())
    }

    #[inline]
    pub fn shutdown(&self) -> std::io::Result<()> {
        self.flush()
    }

    #[inline]
    pub fn set_physic_msg_timestamp(&self, physic_msg_timestamp: u64) {
        self.physic_msg_timestamp.store(physic_msg_timestamp, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_logics_msg_timestamp(&self, logics_msg_timestamp: u64) {
        self.logics_msg_timestamp.store(logics_msg_timestamp, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_index_msg_timestamp(&self, index_msg_timestamp: u64) {
        self.index_msg_timestamp.store(index_msg_timestamp, Ordering::Relaxed);
    }

    /// Raises the index timestamp to `index_msg_timestamp` and never lowers it, so that flushes of
    /// full index files that finish out of order keep the newest one.
    #[inline]
    pub fn advance_index_msg_timestamp(&self, index_msg_timestamp: u64) {
        self.index_msg_timestamp
            .fetch_max(index_msg_timestamp, Ordering::Relaxed);
    }

    /// Returns the last flushed state of the newest index file, if one was recorded.
    #[inline]
    pub fn index_flush_point(&self) -> Option<IndexFlushPoint> {
        *self.index_flush_point.lock()
    }

    /// Replaces the index flush point. It reaches the disk with the next [`Self::flush`].
    #[inline]
    pub fn set_index_flush_point(&self, index_flush_point: IndexFlushPoint) {
        *self.index_flush_point.lock() = Some(index_flush_point);
    }

    #[inline]
    pub fn set_master_flushed_offset(&self, master_flushed_offset: u64) {
        self.master_flushed_offset
            .store(master_flushed_offset, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_confirm_phy_offset(&self, confirm_phy_offset: u64) {
        self.confirm_phy_offset.store(confirm_phy_offset, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_index_safe_phy_offset(&self, index_safe_phy_offset: u64) {
        self.index_safe_phy_offset
            .store(index_safe_phy_offset, Ordering::Relaxed);
    }

    #[inline]
    pub fn advance_index_safe_phy_offset(&self, index_safe_phy_offset: u64) {
        let mut current = self.index_safe_phy_offset.load(Ordering::Relaxed);
        while index_safe_phy_offset > current {
            match self.index_safe_phy_offset.compare_exchange_weak(
                current,
                index_safe_phy_offset,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    #[inline]
    pub fn physic_msg_timestamp(&self) -> u64 {
        self.physic_msg_timestamp.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn logics_msg_timestamp(&self) -> u64 {
        self.logics_msg_timestamp.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn index_msg_timestamp(&self) -> u64 {
        self.index_msg_timestamp.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn master_flushed_offset(&self) -> u64 {
        self.master_flushed_offset.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn confirm_phy_offset(&self) -> u64 {
        self.confirm_phy_offset.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn index_safe_phy_offset(&self) -> u64 {
        self.index_safe_phy_offset.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn get_min_timestamp(&self) -> u64 {
        let min = self
            .physic_msg_timestamp
            .load(Ordering::Relaxed)
            .min(self.logics_msg_timestamp.load(Ordering::Relaxed)) as i64;
        let min = min - 1000 * 3;
        min.max(0) as u64
    }

    #[inline]
    pub fn get_min_timestamp_index(&self) -> u64 {
        self.get_min_timestamp()
            .min(self.index_msg_timestamp.load(Ordering::Relaxed))
    }
}

fn read_checkpoint_u64(mmap: &[u8], offset: usize, field_name: &str) -> io::Result<u64> {
    let bytes = mmap.get(offset..offset + 8).ok_or_else(|| {
        invalid_checkpoint_error(format!(
            "checkpoint file is too small to read {field_name} at offset {offset}"
        ))
    })?;
    let mut value = [0; 8];
    value.copy_from_slice(bytes);
    Ok(u64::from_be_bytes(value))
}

fn invalid_checkpoint_error(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn store_checkpoint_persists_index_safe_phy_offset() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let checkpoint = StoreCheckpoint::new(&checkpoint_path).unwrap();

        checkpoint.set_index_safe_phy_offset(1024);
        checkpoint.advance_index_safe_phy_offset(2048);
        checkpoint.advance_index_safe_phy_offset(1536);
        checkpoint.flush().unwrap();

        let reloaded = StoreCheckpoint::new(&checkpoint_path).unwrap();
        assert_eq!(reloaded.index_safe_phy_offset(), 2048);
    }

    fn index_flush_point() -> IndexFlushPoint {
        IndexFlushPoint {
            header: rocketmq_store_local::index::codec::IndexHeaderRecord {
                begin_timestamp: 1_700_000_000_000,
                end_timestamp: 1_700_000_005_000,
                begin_phy_offset: 0,
                end_phy_offset: 4096,
                hash_slot_count: 7,
                index_count: 12,
            },
            safe_offset: 5000,
        }
    }

    #[test]
    fn index_flush_point_follows_the_48_bytes_java_and_older_versions_use() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let checkpoint = StoreCheckpoint::new(&checkpoint_path).unwrap();
        checkpoint.set_physic_msg_timestamp(1);
        checkpoint.set_logics_msg_timestamp(2);
        checkpoint.set_index_msg_timestamp(3);
        checkpoint.set_master_flushed_offset(4);
        checkpoint.set_confirm_phy_offset(5);
        checkpoint.set_index_safe_phy_offset(6);
        checkpoint.set_index_flush_point(index_flush_point());
        checkpoint.flush().unwrap();
        drop(checkpoint);

        let bytes = std::fs::read(&checkpoint_path).unwrap();
        assert_eq!(bytes.len(), OS_PAGE_SIZE as usize);
        for (field, value) in (1..=6_u64).enumerate() {
            assert_eq!(bytes[field * 8..field * 8 + 8], value.to_be_bytes());
        }
        assert_eq!(bytes[48..104], index_flush_point().encode());
        assert!(bytes[104..].iter().all(|byte| *byte == 0));

        let reloaded = StoreCheckpoint::new(&checkpoint_path).unwrap();
        assert_eq!(reloaded.index_flush_point(), Some(index_flush_point()));
    }

    #[test]
    fn index_flush_point_survives_a_version_that_writes_only_the_first_48_bytes() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let checkpoint = StoreCheckpoint::new(&checkpoint_path).unwrap();
        checkpoint.set_index_flush_point(index_flush_point());
        checkpoint.flush().unwrap();
        drop(checkpoint);

        // Java 5.5.0 and older Rust versions rewrite bytes 0 to 48 only.
        let mut bytes = std::fs::read(&checkpoint_path).unwrap();
        bytes[..48].fill(0x11);
        std::fs::write(&checkpoint_path, &bytes).unwrap();
        let reloaded = StoreCheckpoint::new(&checkpoint_path).unwrap();
        assert_eq!(reloaded.index_flush_point(), Some(index_flush_point()));
        assert_eq!(reloaded.index_msg_timestamp(), 0x1111_1111_1111_1111);
        drop(reloaded);

        // A flush without a record keeps the bytes it cannot read.
        bytes[48..104].copy_from_slice(&[0x22; 56]);
        std::fs::write(&checkpoint_path, &bytes).unwrap();
        let unreadable = StoreCheckpoint::new(&checkpoint_path).unwrap();
        assert_eq!(unreadable.index_flush_point(), None);
        unreadable.flush().unwrap();
        drop(unreadable);
        assert_eq!(std::fs::read(&checkpoint_path).unwrap()[48..104], [0x22; 56]);
    }

    #[test]
    fn a_checkpoint_without_a_flush_point_has_none() {
        let temp_dir = tempdir().unwrap();
        let checkpoint_path = temp_dir.path().join("checkpoint");
        let mut bytes = vec![0_u8; OS_PAGE_SIZE as usize];
        bytes[16..24].copy_from_slice(&42_u64.to_be_bytes());
        std::fs::write(&checkpoint_path, &bytes).unwrap();

        let checkpoint = StoreCheckpoint::new(&checkpoint_path).unwrap();

        assert_eq!(checkpoint.index_msg_timestamp(), 42);
        assert_eq!(checkpoint.index_flush_point(), None);
    }

    #[test]
    fn index_msg_timestamp_only_advances() {
        let temp_dir = tempdir().unwrap();
        let checkpoint = StoreCheckpoint::new(temp_dir.path().join("checkpoint")).unwrap();

        checkpoint.advance_index_msg_timestamp(20);
        checkpoint.advance_index_msg_timestamp(10);

        assert_eq!(checkpoint.index_msg_timestamp(), 20);
    }
}
