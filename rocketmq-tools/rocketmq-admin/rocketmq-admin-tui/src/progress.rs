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

//! Progress passed synchronously to the command task, before the lossy UI queue.

use rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent;

use crate::text::escape_line;

pub(crate) enum CommandProgress<'a> {
    Text(String),
    Monitoring {
        sequence: usize,
        event: MonitoringProgress<'a>,
    },
}

impl CommandProgress<'_> {
    pub(crate) fn into_message(self) -> String {
        match self {
            Self::Text(message) => message,
            Self::Monitoring { sequence, event } => event.message(sequence),
        }
    }
}

/// Borrow only identities and copy measurements from Core. Free-form error and
/// analysis text stay in the final result and never enter the progress snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MonitoringProgress<'a> {
    BeginRound {
        round: u32,
        timestamp_millis: u64,
    },
    UndoneMsgs {
        round: u32,
        consumer_group: &'a str,
        topic: &'a str,
        undone_msgs_total: i64,
        undone_msgs_single_mq: i64,
        undone_msgs_delay_time_millis: Option<i64>,
    },
    ConsumerRunningInfo {
        round: u32,
        consumer_group: &'a str,
        client_count: usize,
        subscription_consistent: Option<bool>,
    },
    Error {
        round: u32,
        consumer_group: Option<&'a str>,
        operation: &'a str,
    },
    EndRound {
        round: u32,
        elapsed_millis: u64,
        groups_scanned: usize,
        events_emitted: usize,
    },
}

impl<'a> From<&'a MonitoringEvent> for MonitoringProgress<'a> {
    fn from(event: &'a MonitoringEvent) -> Self {
        match event {
            MonitoringEvent::BeginRound {
                round,
                timestamp_millis,
            } => Self::BeginRound {
                round: *round,
                timestamp_millis: *timestamp_millis,
            },
            MonitoringEvent::UndoneMsgs {
                round,
                consumer_group,
                topic,
                undone_msgs_total,
                undone_msgs_single_mq,
                undone_msgs_delay_time_millis,
            } => Self::UndoneMsgs {
                round: *round,
                consumer_group,
                topic,
                undone_msgs_total: *undone_msgs_total,
                undone_msgs_single_mq: *undone_msgs_single_mq,
                undone_msgs_delay_time_millis: *undone_msgs_delay_time_millis,
            },
            MonitoringEvent::ConsumerRunningInfo {
                round,
                consumer_group,
                client_count,
                subscription_consistent,
                process_queue_analysis: _,
            } => Self::ConsumerRunningInfo {
                round: *round,
                consumer_group,
                client_count: *client_count,
                subscription_consistent: *subscription_consistent,
            },
            MonitoringEvent::Error {
                round,
                consumer_group,
                operation,
                error: _,
            } => Self::Error {
                round: *round,
                consumer_group: consumer_group.as_deref(),
                operation,
            },
            MonitoringEvent::EndRound {
                round,
                elapsed_millis,
                groups_scanned,
                events_emitted,
            } => Self::EndRound {
                round: *round,
                elapsed_millis: *elapsed_millis,
                groups_scanned: *groups_scanned,
                events_emitted: *events_emitted,
            },
        }
    }
}

impl MonitoringProgress<'_> {
    fn message(self, sequence: usize) -> String {
        let detail = match self {
            Self::BeginRound { round, .. } => format!("begin round {round}"),
            Self::UndoneMsgs {
                round,
                consumer_group,
                topic,
                undone_msgs_total,
                ..
            } => format!("round {round} {consumer_group}/{topic} lag {undone_msgs_total}"),
            Self::ConsumerRunningInfo {
                round,
                consumer_group,
                client_count,
                subscription_consistent,
            } => {
                let consistent = match subscription_consistent {
                    Some(true) => "true",
                    Some(false) => "false",
                    None => "unknown",
                };
                format!("round {round} {consumer_group} running clients {client_count}, subscription consistent: {consistent}")
            }
            Self::Error {
                round,
                consumer_group,
                operation,
            } => {
                format!(
                    "round {round} {} {operation} failed",
                    consumer_group.unwrap_or("cluster")
                )
            }
            Self::EndRound {
                round,
                elapsed_millis,
                groups_scanned,
                ..
            } => {
                format!("end round {round}, scanned {groups_scanned} groups in {elapsed_millis} ms")
            }
        };
        format!("monitor event {sequence}: {}", escape_line(&detail))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(source: &MonitoringEvent, expected: MonitoringProgress<'_>, text: &str) {
        let event = MonitoringProgress::from(source);
        assert_eq!(event, expected);
        let update = CommandProgress::Monitoring { sequence: 9, event };
        assert_eq!(update.into_message(), format!("monitor event 9: {text}"));
    }

    #[test]
    fn monitoring_rounds_retain_core_counters_without_inferring_completion() {
        check(
            &MonitoringEvent::BeginRound {
                round: 3,
                timestamp_millis: u64::MAX,
            },
            MonitoringProgress::BeginRound {
                round: 3,
                timestamp_millis: u64::MAX,
            },
            "begin round 3",
        );
        check(
            &MonitoringEvent::EndRound {
                round: 3,
                elapsed_millis: 70,
                groups_scanned: 12,
                events_emitted: 5,
            },
            MonitoringProgress::EndRound {
                round: 3,
                elapsed_millis: 70,
                groups_scanned: 12,
                events_emitted: 5,
            },
            "end round 3, scanned 12 groups in 70 ms",
        );
    }

    #[test]
    fn monitoring_lag_retains_signed_values_and_optional_delay_before_formatting() {
        for delay in [None, Some(0), Some(i64::MIN)] {
            let group = "Group\rA";
            let topic = "订单\u{1b}[m";
            check(
                &MonitoringEvent::UndoneMsgs {
                    round: 2,
                    consumer_group: group.into(),
                    topic: topic.into(),
                    undone_msgs_total: i64::MAX,
                    undone_msgs_single_mq: -17,
                    undone_msgs_delay_time_millis: delay,
                },
                MonitoringProgress::UndoneMsgs {
                    round: 2,
                    consumer_group: group,
                    topic,
                    undone_msgs_total: i64::MAX,
                    undone_msgs_single_mq: -17,
                    undone_msgs_delay_time_millis: delay,
                },
                r"round 2 Group\rA/订单\u{1b}[m lag 9223372036854775807",
            );
        }
    }

    #[test]
    fn monitoring_running_info_distinguishes_unknown_and_false_and_omits_analysis() {
        for (consistent, label) in [(None, "unknown"), (Some(false), "false"), (Some(true), "true")] {
            check(
                &MonitoringEvent::ConsumerRunningInfo {
                    round: 1,
                    consumer_group: "orders".into(),
                    client_count: 0,
                    subscription_consistent: consistent,
                    process_queue_analysis: vec!["unstructured queue analysis".into()],
                },
                MonitoringProgress::ConsumerRunningInfo {
                    round: 1,
                    consumer_group: "orders",
                    client_count: 0,
                    subscription_consistent: consistent,
                },
                &format!("round 1 orders running clients 0, subscription consistent: {label}"),
            );
        }
    }

    #[test]
    fn monitoring_errors_retain_scope_and_operation_without_error_payload() {
        for (group, label) in [(None, "cluster"), (Some("orders\n"), r"orders\n")] {
            check(
                &MonitoringEvent::Error {
                    round: 7,
                    consumer_group: group.map(str::to_owned),
                    operation: "fetch\u{9b}topics".into(),
                    error: "token=fixture\nbody=private".into(),
                },
                MonitoringProgress::Error {
                    round: 7,
                    consumer_group: group,
                    operation: "fetch\u{9b}topics",
                },
                &format!(r"round 7 {label} fetch\u{{9b}}topics failed"),
            );
        }
    }
}
