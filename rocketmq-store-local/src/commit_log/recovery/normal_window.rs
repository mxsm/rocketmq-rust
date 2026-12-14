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

const DEFAULT_NORMAL_RECOVERY_COMMIT_LOG_FILES: usize = 3;

/// File window selected for normal CommitLog recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NormalRecoveryFileWindow {
    /// First mapped-file index included in recovery.
    pub start_index: usize,
    /// Effective configured file-count limit reported by Store diagnostics.
    pub file_count_limit: usize,
}

/// Plans the mapped files that normal CommitLog recovery reads.
///
/// After a clean exit, recovery only has to find the end of the valid messages. The derived data
/// covers everything before `covered_offset`, so the window starts at the file that holds this
/// offset. It never spans more than `max_recovery_commit_log_files`, and it is as large as that when
/// `covered_offset` is outside the files, which start at `file_start_offsets` and end at
/// `end_offset`.
pub fn plan_normal_recovery_file_window(
    file_start_offsets: &[i64],
    end_offset: i64,
    max_recovery_commit_log_files: usize,
    covered_offset: i64,
) -> NormalRecoveryFileWindow {
    let file_count_limit = if max_recovery_commit_log_files == 0 {
        DEFAULT_NORMAL_RECOVERY_COMMIT_LOG_FILES
    } else {
        max_recovery_commit_log_files
    };
    let covered_index = if covered_offset <= end_offset {
        file_start_offsets
            .partition_point(|start_offset| *start_offset <= covered_offset)
            .saturating_sub(1)
    } else {
        0
    };
    NormalRecoveryFileWindow {
        start_index: file_start_offsets
            .len()
            .saturating_sub(file_count_limit)
            .max(covered_index),
        file_count_limit,
    }
}
