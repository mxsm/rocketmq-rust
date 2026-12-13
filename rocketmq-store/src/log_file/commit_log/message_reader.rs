// Copyright 2026 The RocketMQ Rust Authors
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

//! Reads of the CommitLog messages that one pull returns.

use std::sync::Arc;

use rocketmq_store_local::mapped_file::ResidencyCheck;

use crate::base::select_result::SelectMappedBufferResult;
use crate::consume_queue::mapped_file_queue::MappedFileQueue;
use crate::log_file::mapped_file::default_mapped_file_impl::DefaultMappedFile;
use crate::log_file::mapped_file::MappedFile;

/// Reads messages by CommitLog offset and keeps the mapped file of the last one, because the
/// messages of a pull mostly lie in the same file.
///
/// A file that expires while the reader holds it rejects further reads, so a message in it is
/// reported missing just as when a lookup no longer finds the file.
pub(crate) struct CommitLogMessageReader<'a> {
    files: &'a MappedFileQueue,
    file_size: i64,
    residency: ResidencyCheck,
    current: Option<Arc<DefaultMappedFile>>,
}

impl<'a> CommitLogMessageReader<'a> {
    pub(super) fn new(files: &'a MappedFileQueue, file_size: usize, residency: ResidencyCheck) -> Self {
        Self {
            files,
            file_size: file_size as i64,
            residency,
            current: None,
        }
    }

    /// Selects the `size` bytes at CommitLog offset `offset`, or returns `None` when they are not
    /// readable.
    pub(crate) fn get_message(&mut self, offset: i64, size: i32) -> Option<SelectMappedBufferResult> {
        let file_size = self.file_size;
        let current = self.current.take().filter(|file| {
            let start = file.get_file_from_offset() as i64;
            offset >= start && offset - start < file_size
        });
        let file = match current {
            Some(file) => file,
            None => self.files.find_mapped_file_by_offset(offset, offset == 0)?,
        };
        let file = self.current.insert(file);
        // CommitLog segments are append-only, so reads borrow committed bytes of the active
        // segment instead of copying them under its writer lock.
        let mut selected = file
            .try_select_committed_range((offset % file_size) as i32, size, self.residency)
            .ok()
            .flatten()?;
        if !selected.is_range_backed() {
            selected.try_attach_mapped_file(Arc::clone(file));
        }
        Some(selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE_SIZE: usize = 4096;
    const MESSAGE_SIZE: i32 = 512;

    /// Three files of eight messages, the last of which is half full.
    fn queue(root: &tempfile::TempDir) -> MappedFileQueue {
        let queue = MappedFileQueue::new(root.path().to_string_lossy().into_owned(), FILE_SIZE as u64, None);
        for index in 0..20 {
            let file = queue
                .get_last_mapped_file()
                .filter(|file| !file.is_full())
                .unwrap_or_else(|| {
                    queue
                        .try_create_mapped_file(index as u64 * MESSAGE_SIZE as u64)
                        .expect("create a mapped file")
                });
            assert!(file.append_message_bytes(&bytes::Bytes::from(vec![index as u8 + 1; MESSAGE_SIZE as usize])));
        }
        assert_eq!(queue.get_max_offset(), 20 * i64::from(MESSAGE_SIZE));
        queue
    }

    fn reader(queue: &MappedFileQueue) -> CommitLogMessageReader<'_> {
        CommitLogMessageReader::new(queue, FILE_SIZE, ResidencyCheck::AssumeResident)
    }

    fn describe(selected: Option<SelectMappedBufferResult>) -> Option<(u64, Vec<u8>)> {
        selected.map(|selected| (selected.start_offset(), selected.get_buffer().to_vec()))
    }

    #[test]
    fn a_shared_reader_returns_what_single_lookups_return() {
        let root = tempfile::tempdir().unwrap();
        let queue = queue(&root);
        let size = i64::from(MESSAGE_SIZE);
        let mut shared = reader(&queue);
        // Forward over both file boundaries, backward, across the written end, and outside the log.
        let offsets = (0..24).map(|index| index * size).chain([
            0,
            15 * size,
            16 * size,
            7 * size,
            8 * size - 1,
            -size,
            100 * size,
            3 * size,
        ]);
        let mut found = 0;
        for offset in offsets {
            let expected = describe(reader(&queue).get_message(offset, MESSAGE_SIZE));
            assert_eq!(
                describe(shared.get_message(offset, MESSAGE_SIZE)),
                expected,
                "offset {offset}"
            );
            found += usize::from(expected.is_some());
        }
        assert_eq!(found, 25, "every message of the log is readable");
    }

    #[test]
    fn a_reader_does_not_serve_a_file_that_expired() {
        let root = tempfile::tempdir().unwrap();
        let queue = queue(&root);
        let mut shared = reader(&queue);
        let held = shared.get_message(0, MESSAGE_SIZE).expect("the first message");

        queue.delete_expired_file_by_time_before(i64::MAX, 0, 0, true, 1, None);

        assert!(shared.get_message(i64::from(MESSAGE_SIZE), MESSAGE_SIZE).is_none());
        assert_eq!(
            held.get_buffer(),
            &[1; MESSAGE_SIZE as usize],
            "a selection outlives the expiry"
        );
        let next_file = FILE_SIZE as i64;
        assert_eq!(
            describe(shared.get_message(next_file, MESSAGE_SIZE)),
            Some((next_file as u64, vec![9; MESSAGE_SIZE as usize]))
        );
    }
}
