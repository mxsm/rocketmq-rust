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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use tracing::warn;

const REPORT_INTERVAL_MILLIS: u64 = 1_000;

/// Reports consume queue entries that were built again, at most once a second for the whole store.
///
/// After a crash, recovery dispatches messages whose entries usually exist already. That can be
/// every message of several CommitLog files, so a line for each of them would take longer than the
/// recovery itself.
#[derive(Debug, Default)]
pub(crate) struct RepeatedBuildLog {
    skipped: AtomicU64,
    next_report_millis: AtomicU64,
}

impl RepeatedBuildLog {
    /// Records one entry of `topic` and `queue_id` that was skipped because it exists.
    pub(crate) fn record(&self, topic: &str, queue_id: i32, max_physical_offset: i64, offset: i64, size: i32) {
        if let Some(skipped) = self.count(rocketmq_runtime::common::time_utils::current_millis()) {
            warn!(
                "Skipped {} consume queue entries that were already built, last: topic={}, queueId={}, \
                 maxPhysicOffset={}, phyOffset={}, size={}",
                skipped, topic, queue_id, max_physical_offset, offset, size
            );
        }
    }

    /// Counts one skipped entry and returns how many to report, if a report is due.
    fn count(&self, now_millis: u64) -> Option<u64> {
        self.skipped.fetch_add(1, Ordering::Relaxed);
        let next_report = self.next_report_millis.load(Ordering::Relaxed);
        let due = now_millis >= next_report
            && self
                .next_report_millis
                .compare_exchange(
                    next_report,
                    now_millis + REPORT_INTERVAL_MILLIS,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok();
        due.then(|| self.skipped.swap(0, Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_builds_are_reported_once_per_interval() {
        let log = RepeatedBuildLog::default();

        assert_eq!(log.count(5_000), Some(1));
        assert_eq!(log.count(5_000), None);
        assert_eq!(log.count(5_999), None);
        assert_eq!(log.count(6_000), Some(3));
        assert_eq!(log.count(9_000), Some(1));
    }
}
