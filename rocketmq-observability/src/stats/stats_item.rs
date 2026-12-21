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

use std::collections::LinkedList;
use std::fmt;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use rocketmq_runtime::common::time_utils::current_millis;
use tracing::info;

use crate::stats::call_snapshot::CallSnapshot;
use crate::stats::stats_snapshot::StatsSnapshot;
use crate::stats::striped_counter::StripedCounter;

pub struct StatsItem {
    /// Summed like Java's `LongAdder`, because hot items such as a Broker's total put count are
    /// written by every core.
    value: StripedCounter,
    times: StripedCounter,
    cs_list_minute: Mutex<LinkedList<CallSnapshot>>,
    cs_list_hour: Mutex<LinkedList<CallSnapshot>>,
    cs_list_day: Mutex<LinkedList<CallSnapshot>>,
    last_update_timestamp: AtomicU64,
    /// Set once the owning `StatsItemSet` removes the item.
    retired: AtomicBool,
    stats_name: String,
    stats_key: String,
}

impl StatsItem {
    pub fn new(stats_name: &str, stats_key: &str) -> Self {
        StatsItem {
            value: StripedCounter::default(),
            times: StripedCounter::default(),
            cs_list_minute: Mutex::new(LinkedList::new()),
            cs_list_hour: Mutex::new(LinkedList::new()),
            cs_list_day: Mutex::new(LinkedList::new()),
            last_update_timestamp: AtomicU64::new(current_millis()),
            retired: AtomicBool::new(false),
            stats_name: stats_name.to_string(),
            stats_key: stats_key.to_string(),
        }
    }

    /// Returns whether the owning [`StatsItemSet`](crate::stats::stats_item_set::StatsItemSet)
    /// removed this item. Updates to a retired item are no longer reported, so a caller that keeps
    /// the item resolves it from the set again.
    ///
    /// The flag is a hint: an update that races with the removal can still land in the retired
    /// item, as it can for any `Arc` obtained from the set before the removal.
    #[inline]
    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Relaxed)
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Relaxed);
    }

    /// Calls [`Self::add`] with `delta` for the value counter and 1 for the times counter.
    #[inline]
    pub fn increment(&self, delta: u64) {
        self.add(delta, 1);
    }

    /// Adds `value_delta` to the value counter and `times_delta` to the times counter.
    /// The two updates are separate. A concurrent reader may observe one before the other.
    ///
    /// Also records the current wall-clock millisecond as the last-update timestamp, which is
    /// used by idle-entry eviction in
    /// [`StatsItemSet::clean_resource`](crate::stats::stats_item_set::StatsItemSet::clean_resource).
    #[inline]
    pub fn add(&self, value_delta: u64, times_delta: u64) {
        self.value.add(value_delta);
        self.times.add(times_delta);
        // Writing the shared word only when the millisecond changes keeps concurrent writers from
        // invalidating each other's cache line on every addition.
        let now = current_millis();
        if self.last_update_timestamp.load(Ordering::Relaxed) != now {
            self.last_update_timestamp.store(now, Ordering::Relaxed);
        }
    }

    /// Returns the observed sum of the accumulated value counter.
    ///
    /// The base counter and any stripes are read separately with relaxed
    /// ordering. Concurrent updates may be observed at different points in
    /// the read.
    #[inline]
    pub fn get_value(&self) -> u64 {
        self.value.sum()
    }

    /// Returns the observed sum of the times counter.
    /// Each `increment` contributes one. Each `add` contributes its `times_delta`,
    /// which can be zero or greater than one.
    #[inline]
    pub fn get_times(&self) -> u64 {
        self.times.sum()
    }

    /// Returns the last-update timestamp in milliseconds since the Unix epoch.
    ///
    /// It starts at the item's creation time. Calls to [`Self::add`] or
    /// [`Self::increment`] refresh the timestamp.
    #[inline]
    pub fn get_last_update_timestamp(&self) -> u64 {
        self.last_update_timestamp.load(Ordering::Relaxed)
    }

    pub fn compute_stats_data(cs_list: &Mutex<LinkedList<CallSnapshot>>) -> StatsSnapshot {
        let mut stats_snapshot = StatsSnapshot::new();
        let cs_list = cs_list.lock();
        if let (Some(first), Some(last)) = (cs_list.front(), cs_list.back()) {
            let sum = last.get_value() - first.get_value();
            let time_diff = last.get_timestamp().saturating_sub(first.get_timestamp());
            let tps = if time_diff > 0 {
                (sum as f64 * 1000.0) / time_diff as f64
            } else {
                0.0
            };
            let times_diff = last.get_times() - first.get_times();
            let avgpt = if times_diff > 0 {
                sum as f64 / times_diff as f64
            } else {
                0.0
            };
            stats_snapshot.set_sum(sum);
            stats_snapshot.set_tps(tps);
            stats_snapshot.set_avgpt(avgpt);
            stats_snapshot.set_times(times_diff);
        }
        stats_snapshot
    }

    pub fn get_stats_data_in_minute(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_minute)
    }

    pub fn get_stats_data_in_hour(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_hour)
    }

    pub fn get_stats_data_in_day(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_day)
    }

    /// Advances the second-level window; must be called every ~10 s.
    pub fn sampling_in_seconds(&self) {
        let current_value = self.value.sum();
        let current_times = self.times.sum();
        Self::sampling_in_seconds_internal(&self.cs_list_minute, current_value, current_times);
    }

    /// Advances the minute-level window; must be called every ~10 min.
    pub fn sampling_in_minutes_level(&self) {
        let current_value = self.value.sum();
        let current_times = self.times.sum();
        Self::sampling_in_minutes(&self.cs_list_hour, current_value, current_times);
    }

    /// Advances the hour-level window; must be called every ~1 h.
    pub fn sampling_in_hour_level(&self) {
        let current_value = self.value.sum();
        let current_times = self.times.sum();
        Self::sampling_in_hour(&self.cs_list_day, current_value, current_times);
    }

    pub fn sampling_in_seconds_internal(
        cs_list: &Mutex<LinkedList<CallSnapshot>>,
        current_value: u64,
        current_times: u64,
    ) {
        let mut cs_list = cs_list.lock();
        if cs_list.is_empty() {
            cs_list.push_back(CallSnapshot::new(current_millis() - 10 * 1000, 0, 0));
        }
        cs_list.push_back(CallSnapshot::new(current_millis(), current_times, current_value));
        if cs_list.len() > 7 {
            cs_list.pop_front();
        }
    }

    pub fn sampling_in_minutes(cs_list: &Mutex<LinkedList<CallSnapshot>>, current_value: u64, current_times: u64) {
        let mut cs_list = cs_list.lock();
        if cs_list.is_empty() {
            cs_list.push_back(CallSnapshot::new(current_millis() - 10 * 60 * 1000, 0, 0));
        }
        cs_list.push_back(CallSnapshot::new(current_millis(), current_times, current_value));
        if cs_list.len() > 7 {
            cs_list.pop_front();
        }
    }

    pub fn sampling_in_hour(cs_list: &Mutex<LinkedList<CallSnapshot>>, current_value: u64, current_times: u64) {
        let mut cs_list = cs_list.lock();
        if cs_list.is_empty() {
            cs_list.push_back(CallSnapshot::new(current_millis() - 60 * 60 * 1000, 0, 0));
        }
        cs_list.push_back(CallSnapshot::new(current_millis(), current_times, current_value));
        if cs_list.len() > 25 {
            cs_list.pop_front();
        }
    }

    pub fn print_at_minutes(stats_name: &str, stats_key: &str, cs_list: &Mutex<LinkedList<CallSnapshot>>) {
        let ss = Self::compute_stats_data(cs_list);
        info!(
            "[{}] [{}] Stats In One Minute, {}",
            stats_name,
            stats_key,
            Self::stat_print_detail(ss)
        );
    }

    pub fn print_at_hour(stats_name: &str, stats_key: &str, cs_list: &Mutex<LinkedList<CallSnapshot>>) {
        let ss = Self::compute_stats_data(cs_list);
        info!(
            "[{}] [{}] Stats In One Hour, {}",
            stats_name,
            stats_key,
            Self::stat_print_detail(ss)
        );
    }

    pub fn print_at_day(stats_name: &str, stats_key: &str, cs_list: &Mutex<LinkedList<CallSnapshot>>) {
        let ss = Self::compute_stats_data(cs_list);
        info!(
            "[{}] [{}] Stats In One Day, {}",
            stats_name,
            stats_key,
            Self::stat_print_detail(ss)
        );
    }

    pub fn stat_print_detail(ss: StatsSnapshot) -> String {
        format!(
            "SUM: {} TPS: {:.2} AVGPT: {:.2}",
            ss.get_sum(),
            ss.get_tps(),
            ss.get_avgpt()
        )
    }

    pub fn compute_next_minutes_time_millis() -> u64 {
        (current_millis() / 60000 + 1) * 60000
    }

    pub fn compute_next_hour_time_millis() -> u64 {
        (current_millis() / 3600000 + 1) * 3600000
    }

    pub fn compute_next_morning_time_millis() -> u64 {
        let now = current_millis();
        let current_day = now / (24 * 3600000);
        (current_day + 1) * 24 * 3600000
    }
}

impl fmt::Debug for StatsItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatsItem")
            .field("value", &self.value.sum())
            .field("times", &self.times.sum())
            .field("stats_name", &self.stats_name)
            .field("stats_key", &self.stats_key)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::LinkedList;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn stats_item_initializes_correctly() {
        let stats_item = StatsItem::new("TestName", "TestKey");
        assert_eq!(stats_item.get_value(), 0);
        assert_eq!(stats_item.get_times(), 0);
        assert_eq!(stats_item.stats_name, "TestName");
        assert_eq!(stats_item.stats_key, "TestKey");
        // last_update_timestamp is set to creation time, not zero
        assert!(stats_item.get_last_update_timestamp() > 0);
    }

    #[test]
    fn compute_stats_data_returns_correct_snapshot() {
        let cs_list = Mutex::new(LinkedList::new());
        {
            let mut list = cs_list.lock();
            list.push_back(CallSnapshot::new(1000, 10, 100));
            list.push_back(CallSnapshot::new(2000, 20, 200));
        }
        let snapshot = StatsItem::compute_stats_data(&cs_list);
        assert_eq!(snapshot.get_sum(), 100);
        assert_eq!(snapshot.get_tps(), 100.0);
        assert_eq!(snapshot.get_times(), 10);
        assert_eq!(snapshot.get_avgpt(), 10.0);
    }

    #[test]
    fn get_stats_data_in_minute_returns_correct_snapshot() {
        let stats_item = StatsItem::new("TestName", "TestKey");
        let snapshot = stats_item.get_stats_data_in_minute();
        assert_eq!(snapshot.get_sum(), 0);
        assert_eq!(snapshot.get_tps(), 0.0);
        assert_eq!(snapshot.get_times(), 0);
        assert_eq!(snapshot.get_avgpt(), 0.0);
    }

    #[test]
    fn get_stats_data_in_hour_returns_correct_snapshot() {
        let stats_item = StatsItem::new("TestName", "TestKey");
        let snapshot = stats_item.get_stats_data_in_hour();
        assert_eq!(snapshot.get_sum(), 0);
        assert_eq!(snapshot.get_tps(), 0.0);
        assert_eq!(snapshot.get_times(), 0);
        assert_eq!(snapshot.get_avgpt(), 0.0);
    }

    #[test]
    fn get_stats_data_in_day_returns_correct_snapshot() {
        let stats_item = StatsItem::new("TestName", "TestKey");
        let snapshot = stats_item.get_stats_data_in_day();
        assert_eq!(snapshot.get_sum(), 0);
        assert_eq!(snapshot.get_tps(), 0.0);
        assert_eq!(snapshot.get_times(), 0);
        assert_eq!(snapshot.get_avgpt(), 0.0);
    }

    #[test]
    fn test_increment_updates_value_and_times() {
        let stats = StatsItem::new("test", "key");
        stats.increment(100);
        assert_eq!(stats.get_value(), 100);
        assert_eq!(stats.get_times(), 1);

        stats.increment(50);
        assert_eq!(stats.get_value(), 150);
        assert_eq!(stats.get_times(), 2);
    }

    #[test]
    fn test_multi_threaded_increment_atomicity() {
        use std::thread;
        let stats = Arc::new(StatsItem::new("test", "key"));
        let mut handles = vec![];

        // Spawn 10 threads, each incrementing 1000 times
        for _ in 0..10 {
            let stats_clone = Arc::clone(&stats);
            let handle = thread::spawn(move || {
                for _ in 0..1000 {
                    stats_clone.increment(1);
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.join().unwrap();
        }

        // Verify atomicity: 10 threads * 1000 increments = 10000
        assert_eq!(stats.get_value(), 10_000);
        assert_eq!(stats.get_times(), 10_000);
    }

    #[test]
    fn test_sampling_captures_current_values() {
        let stats = StatsItem::new("test", "key");

        stats.increment(100);
        stats.increment(200);
        stats.increment(300);

        stats.sampling_in_seconds();

        let snapshot = stats.get_stats_data_in_minute();
        assert!(snapshot.get_sum() > 0, "Snapshot should capture incremented value");
        assert!(snapshot.get_times() > 0, "Snapshot should capture times");
    }

    #[test]
    fn test_tps_and_avgpt_calculation() {
        let cs_list = Mutex::new(LinkedList::new());

        // Add snapshots with known values
        // t=0ms: 0 calls, value=0
        // t=1000ms: 10 calls, value=500
        {
            let mut list = cs_list.lock();
            list.push_back(CallSnapshot::new(0, 0, 0));
            list.push_back(CallSnapshot::new(1000, 10, 500));
        }

        let snapshot = StatsItem::compute_stats_data(&cs_list);

        // TPS = (500 - 0) * 1000 / (1000 - 0) = 500
        assert_eq!(snapshot.get_tps(), 500.0);

        // AVGPT = (500 - 0) / (10 - 0) = 50
        assert_eq!(snapshot.get_avgpt(), 50.0);

        // Sum = 500 - 0 = 500
        assert_eq!(snapshot.get_sum(), 500);

        // Times = 10 - 0 = 10
        assert_eq!(snapshot.get_times(), 10);
    }

    #[test]
    fn test_concurrent_read_write() {
        use std::thread;
        use std::time::Duration;

        let stats = Arc::new(StatsItem::new("concurrent", "test"));
        let stats_writer = Arc::clone(&stats);
        let stats_reader = Arc::clone(&stats);

        // Writer thread: continuously increment
        let writer = thread::spawn(move || {
            for _ in 0..1000 {
                stats_writer.increment(1);
                thread::sleep(Duration::from_micros(10));
            }
        });

        // Reader thread: continuously read values
        let reader = thread::spawn(move || {
            let mut last_value = 0;
            for _ in 0..1000 {
                let current = stats_reader.get_value();
                // Value should monotonically increase or stay same
                assert!(
                    current >= last_value,
                    "Value decreased! Was {}, now {}",
                    last_value,
                    current
                );
                last_value = current;
                thread::sleep(Duration::from_micros(10));
            }
        });

        writer.join().unwrap();
        reader.join().unwrap();

        assert_eq!(stats.get_value(), 1000);
    }

    #[test]
    fn test_zero_times_avgpt_calculation() {
        let cs_list = Mutex::new(LinkedList::new());

        // Add snapshots with same times (delta = 0)
        {
            let mut list = cs_list.lock();
            list.push_back(CallSnapshot::new(0, 5, 100));
            list.push_back(CallSnapshot::new(1000, 5, 200));
        }

        let snapshot = StatsItem::compute_stats_data(&cs_list);

        // When times_diff is 0, avgpt should be 0.0 (not division by zero)
        assert_eq!(snapshot.get_avgpt(), 0.0);
    }
}
