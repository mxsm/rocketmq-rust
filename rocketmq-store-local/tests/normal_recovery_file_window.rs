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

use rocketmq_store_local::commit_log::recovery::plan_normal_recovery_file_window;
use rocketmq_store_local::commit_log::recovery::NormalRecoveryFileWindow;

fn window(file_count: i64, configured_limit: usize, covered_offset: i64) -> NormalRecoveryFileWindow {
    let first_offset = 1_000;
    let file_start_offsets: Vec<_> = (0..file_count).map(|index| first_offset + index * 100).collect();
    plan_normal_recovery_file_window(
        &file_start_offsets,
        first_offset + file_count * 100,
        configured_limit,
        covered_offset,
    )
}

#[test]
fn normal_recovery_file_window_preserves_default_and_explicit_limits() {
    let cases = [
        (0, 0, 0, 3),
        (1, 0, 0, 3),
        (3, 0, 0, 3),
        (5, 0, 2, 3),
        (5, 1, 4, 1),
        (5, 2, 3, 2),
        (5, 10, 0, 10),
        (5, usize::MAX, 0, usize::MAX),
    ];

    for (file_count, configured_limit, start_index, file_count_limit) in cases {
        for uncovered_offset in [-1, 0, 999, 100_000] {
            assert_eq!(
                window(file_count, configured_limit, uncovered_offset),
                NormalRecoveryFileWindow {
                    start_index,
                    file_count_limit,
                },
            );
        }
    }
}

#[test]
fn normal_recovery_file_window_starts_at_the_file_of_the_covered_offset() {
    for (covered_offset, start_index) in [
        (1_000, 0),
        (1_099, 0),
        (1_100, 1),
        (1_250, 2),
        (1_499, 4),
        (1_500, 4),
        (1_501, 0),
    ] {
        assert_eq!(
            window(5, 30, covered_offset).start_index,
            start_index,
            "{covered_offset}"
        );
    }
    // The limit still applies when the covered offset is further back.
    assert_eq!(window(5, 2, 1_100).start_index, 3);
    assert_eq!(window(5, 2, 1_450).start_index, 4);
}
