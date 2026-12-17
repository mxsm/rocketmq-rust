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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How far the recorded time may fall behind the last request.
const RESOLUTION_MILLIS: u64 = 1_000;

/// Tracks an approximate last request time shared by a session's callers.
///
/// To reduce writes to the shared cache line, `record` skips the store
/// when the supplied timestamp differs from the observed value by less
/// than one second. Concurrent callers can observe the same old value
/// and both store an update.
pub(super) struct LastUse {
    recorded_millis: AtomicU64,
}

impl LastUse {
    pub(super) const fn new(now_millis: u64) -> Self {
        Self {
            recorded_millis: AtomicU64::new(now_millis),
        }
    }

    /// Records a request sent at `now_millis`.
    pub(super) fn record(&self, now_millis: u64) {
        // The distance in both directions, so that a clock set back is followed at once.
        if now_millis.abs_diff(self.recorded_millis.load(Ordering::Relaxed)) >= RESOLUTION_MILLIS {
            self.recorded_millis.store(now_millis, Ordering::Relaxed);
        }
    }

    /// How long the session has certainly been idle at `now_millis`.
    ///
    /// Requests sent less than a second after the recorded time are not recorded. This allows for
    /// them, so a session in use never looks idle, however short the idle limit is.
    pub(super) fn idle_for_at(&self, now_millis: u64) -> Duration {
        let last_possible_use = self
            .recorded_millis
            .load(Ordering::Relaxed)
            .saturating_add(RESOLUTION_MILLIS);
        Duration::from_millis(now_millis.saturating_sub(last_possible_use))
    }

    #[cfg(test)]
    pub(super) fn set_for_test(&self, millis: u64) {
        self.recorded_millis.store(millis, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: u64 = 1_700_000_000_000;

    fn recorded(last_use: &LastUse) -> u64 {
        last_use.recorded_millis.load(Ordering::Relaxed)
    }

    #[test]
    fn a_request_is_recorded_at_most_once_a_second() {
        let last_use = LastUse::new(START);
        last_use.record(START + 999);
        assert_eq!(recorded(&last_use), START);
        last_use.record(START + 1_000);
        assert_eq!(recorded(&last_use), START + 1_000);
        last_use.record(START + 1_001);
        assert_eq!(recorded(&last_use), START + 1_000);
    }

    #[test]
    fn a_session_in_use_is_never_idle() {
        let last_use = LastUse::new(START);
        for now in (START..START + 5_000).step_by(37) {
            last_use.record(now);
            assert_eq!(last_use.idle_for_at(now), Duration::ZERO);
        }
    }

    #[test]
    fn an_unused_session_becomes_idle_at_most_a_second_late() {
        let last_use = LastUse::new(START);
        let last_request = START + 999;
        last_use.record(last_request);

        let idle = last_use.idle_for_at(last_request + 60_000);
        assert!(idle <= Duration::from_secs(60));
        assert!(idle >= Duration::from_secs(59));
    }

    #[test]
    fn a_clock_set_back_is_followed() {
        let last_use = LastUse::new(START);
        last_use.record(START - 3_600_000);
        assert_eq!(recorded(&last_use), START - 3_600_000);
    }
}
