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

//! Operator-only differences. Project the typed fields, never raw broker replies.

use std::fmt::Display;

use rocketmq_admin_core::core::supervised_mutation::{RequestMode, SubscriptionGroupReplacement};
use rocketmq_admin_core::mutation_client_adapter::ChangeDiff;

pub(crate) fn lines(rows: &[ChangeDiff]) -> Vec<String> {
    let mut out = Vec::new();
    // A review contains exactly one kind of change, across one or more masters.
    match rows.first() {
        Some(ChangeDiff::Group { .. }) => {
            out.push("Warning! All 11 group settings will be replaced, including values left at form defaults.".into())
        }
        Some(ChangeDiff::Config { .. }) => out.push(
            "Warning! No automatic rollback, even with rollback_enabled=true. Successful changes remain applied."
                .into(),
        ),
        Some(ChangeDiff::Offset(_)) => out.push("Force is off. Offsets can move back or stay unchanged.".into()),
        Some(ChangeDiff::Mode { .. }) | None => {}
    }

    out.extend(refreshed_lines(rows));
    out
}

/// A conflict result already explains the skipped write. Show only the
/// fresh broker values here, without repeating the confirmation warnings.
pub(crate) fn refreshed_lines(rows: &[ChangeDiff]) -> Vec<String> {
    let mut out = Vec::new();
    for row in rows {
        match row {
            ChangeDiff::Group {
                broker,
                current,
                desired,
            } => {
                out.push(format!("Broker {}", broker_name(broker)));
                group_fields(&mut out, current.as_ref(), desired);
            }
            ChangeDiff::Mode {
                broker,
                current,
                desired,
            } => {
                out.push(format!("Broker {}", broker_name(broker)));
                field(
                    &mut out,
                    "mode",
                    current.map(|v| mode_name(v.mode)),
                    mode_name(desired.mode),
                );
                field(
                    &mut out,
                    "pop_share_queue_num",
                    current.map(|v| v.pop_share_queue_num),
                    desired.pop_share_queue_num,
                );
            }
            ChangeDiff::Config { broker, current, patch } => {
                out.push(format!(
                    "Broker {}  generation {}",
                    broker_name(broker),
                    current.generation
                ));
                macro_rules! setting {
                    ($name:literal, $key:ident) => {
                        if let Some(value) = patch.$key {
                            field(&mut out, $name, Some(current.$key), value);
                        }
                    };
                }
                setting!("autoCreateTopicEnable", auto_create_topic_enable);
                setting!("autoCreateSubscriptionGroup", auto_create_subscription_group);
                setting!("brokerPermission", broker_permission);
                setting!("defaultTopicQueueNums", default_topic_queue_nums);
                setting!("messageIndexEnable", message_index_enable);
                setting!("traceTopicEnable", trace_topic_enable);
            }
            ChangeDiff::Offset(queue) => {
                let effect = if queue.changed {
                    format!("delta {:+}", queue.delta)
                } else {
                    "unchanged".to_owned()
                };
                out.push(format!(
                    "Broker {}  queue {}  {} -> {} ({effect})",
                    broker_name(&queue.broker_name),
                    queue.queue_id,
                    queue.current_offset,
                    queue.planned_offset,
                ));
            }
        }
    }
    out
}

fn group_fields(
    out: &mut Vec<String>,
    current: Option<&SubscriptionGroupReplacement>,
    desired: &SubscriptionGroupReplacement,
) {
    macro_rules! setting {
        ($key:ident) => {
            field(out, stringify!($key), current.map(|v| v.$key), desired.$key);
        };
    }
    setting!(consume_enable);
    setting!(consume_from_min_enable);
    setting!(consume_broadcast_enable);
    setting!(consume_message_orderly);
    setting!(retry_queue_nums);
    setting!(retry_max_times);
    setting!(broker_id);
    setting!(which_broker_when_consume_slowly);
    setting!(notify_consumer_ids_changed_enable);
    setting!(group_sys_flag);
    setting!(consume_timeout_minute);
}

fn field<T: Display>(out: &mut Vec<String>, name: &str, current: Option<T>, desired: T) {
    out.push(match current {
        Some(value) => format!("  {name}  {value} -> {desired}"),
        None => format!("  {name}  absent -> {desired}"),
    });
}

fn mode_name(mode: RequestMode) -> &'static str {
    match mode {
        RequestMode::Pull => "pull",
        RequestMode::Pop => "pop",
    }
}

fn broker_name(name: &str) -> &str {
    if (1..=127).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._%-".contains(&b)) {
        name
    } else {
        "[invalid broker name]"
    }
}

#[cfg(test)]
mod tests;
