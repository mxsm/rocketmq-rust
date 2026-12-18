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

//! How bad a backlog is.
//!
//! The size of a backlog alone says little: a thousand waiting messages are a fraction of a second
//! of traffic on a busy Topic and weeks of it on a quiet one. The consume delay tells the two
//! apart, because it is the backlog measured in time: the size divided by the rate at which the
//! messages arrived. A backlog is therefore graded by size and by delay.

use super::LagFigures;
use super::Thresholds;

/// Severity of the observed backlog. Missing measurements are not evidence of health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    Healthy,
    Low,
    Medium,
    High,
    Critical,
    Unknown,
}

/// Multiple of a threshold from which a backlog is `high`.
const HIGH_MULTIPLE: u64 = 10;

/// Multiple of a threshold from which a backlog is `critical`.
const CRITICAL_MULTIPLE: u64 = 20;

/// The grades of a backlog above the lag threshold, least severe first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Grade {
    Medium,
    High,
    Critical,
}

impl Grade {
    /// Grades `value`, which is above `threshold`, by how many times it exceeds it.
    fn of(value: u64, threshold: u64) -> Self {
        if value >= threshold.saturating_mul(CRITICAL_MULTIPLE) {
            Self::Critical
        } else if value >= threshold.saturating_mul(HIGH_MULTIPLE) {
            Self::High
        } else {
            Self::Medium
        }
    }
}

impl From<Grade> for Severity {
    fn from(grade: Grade) -> Self {
        match grade {
            Grade::Medium => Self::Medium,
            Grade::High => Self::High,
            Grade::Critical => Self::Critical,
        }
    }
}

/// Grades the backlog of `lag`.
///
/// - No queue was observed: `unknown`.
/// - The backlog is at or below the lag threshold: `healthy`.
/// - The backlog is above it, but its consume delay is below the delay threshold: `low`, however
///   large it is. At the rate the messages arrive, it is less than the delay threshold of traffic.
///   This does not hold while `consumption_stopped`: a backlog that nothing consumes is not
///   harmless for being young.
/// - Otherwise the higher of two grades: the size against the lag threshold and the consume delay
///   against the delay threshold. Each is `medium`, `high` from ten times its threshold and
///   `critical` from twenty times. Without a measured delay, the size decides alone.
pub fn grade(lag: LagFigures<'_>, thresholds: &Thresholds, consumption_stopped: bool) -> Severity {
    if lag.queues.queue_count == 0 {
        return Severity::Unknown;
    }
    if lag.total_lag <= thresholds.lag {
        return Severity::Healthy;
    }
    let by_size = Grade::of(
        u64::try_from(lag.total_lag).unwrap_or_default(),
        u64::try_from(thresholds.lag).unwrap_or_default(),
    );
    match lag.delay.consume_delay_ms {
        Some(delay) if delay < thresholds.consume_delay_ms && !consumption_stopped => Severity::Low,
        Some(delay) if delay >= thresholds.consume_delay_ms => {
            by_size.max(Grade::of(delay, thresholds.consume_delay_ms)).into()
        }
        _ => by_size.into(),
    }
}
