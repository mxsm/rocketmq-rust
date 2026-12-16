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

//! Translate a validated manual form into one complete review or one explicit fallback.

use std::ops::RangeInclusive;

use rocketmq_admin_core::core::supervised_mutation::{
    BrokerMutationConfigPatch, RequestMode, RequestModeValue, SubscriptionGroupReplacement,
};
use rocketmq_admin_core::mutation_client_adapter::{ReviewChange, ReviewTarget};
use rocketmq_error::Result;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::ReviewInput;
use crate::admin_facade::TuiAdminFacade;
use crate::errors::argument_invalid;
use crate::state::CommandFormState;

pub(super) fn classify(facade: &TuiAdminFacade, id: &str, form: &CommandFormState) -> Result<ReviewInput> {
    if form.command_id() != id {
        return Err(argument_invalid("command and form do not match"));
    }
    match id {
        "consumer.update_subscription_group" => group(form),
        "consumer.set_consume_mode" => mode(form),
        "broker.config.update_apply" => config(facade, form),
        "offset.reset_by_time" => offset(facade, form),
        "consumer.update_subscription_group_list" => Ok(ReviewInput::Unsupported("Batch subscription group updates.")),
        "offset.reset_by_time_old" => Ok(ReviewInput::Unsupported("Legacy offset reset.")),
        "topic.update" if form.bool_value("unit")? || form.bool_value("has_unit_sub")? => {
            Ok(ReviewInput::Unsupported("Topic unit and has_unit_sub flags."))
        }
        _ => Ok(ReviewInput::Direct),
    }
}

// Match the consumer and broker request builders. Never infer a whole cluster
// from a missing broker or silently ignore one of two supplied targets.
fn target(form: &CommandFormState) -> Result<ReviewTarget> {
    match (
        form.optional_string("broker_addr"),
        form.optional_string("cluster_name"),
    ) {
        (Some(broker), None) => Ok(ReviewTarget::Broker(broker)),
        (None, Some(cluster)) => Ok(ReviewTarget::Cluster(cluster)),
        _ => Err(argument_invalid("select exactly one broker or cluster")),
    }
}

fn group(form: &CommandFormState) -> Result<ReviewInput> {
    let group = form.required_string("group_name")?;
    validate_subscription_group_name(&group).map_err(|_| argument_invalid("invalid group name"))?;
    let replacement = SubscriptionGroupReplacement {
        consume_enable: form.bool_value("consume_enable")?,
        consume_from_min_enable: form.bool_value("consume_from_min_enable")?,
        consume_broadcast_enable: form.bool_value("consume_broadcast_enable")?,
        consume_message_orderly: form.bool_value("consume_message_orderly")?,
        retry_queue_nums: form.number_i32("retry_queue_nums")?,
        retry_max_times: form.number_i32("retry_max_times")?,
        broker_id: form.number_u64("broker_id")?,
        which_broker_when_consume_slowly: form.number_u64("which_broker_when_consume_slowly")?,
        notify_consumer_ids_changed_enable: form.bool_value("notify_consumer_ids_changed_enable")?,
        group_sys_flag: form.number_i32("group_sys_flag")?,
        consume_timeout_minute: form.number_i32("consume_timeout_minute")?,
    };
    if replacement.retry_queue_nums < 0
        || replacement.retry_max_times < 0
        || replacement.group_sys_flag < 0
        || replacement.consume_timeout_minute < 1
    {
        return Err(argument_invalid("invalid subscription group settings"));
    }
    Ok(ReviewInput::Supervised(
        target(form)?,
        ReviewChange::Group { group, replacement },
    ))
}

fn mode(form: &CommandFormState) -> Result<ReviewInput> {
    let mode = match form.enum_string("mode")?.as_str() {
        "pull" => RequestMode::Pull,
        "pop" => RequestMode::Pop,
        _ => return Err(argument_invalid("invalid consume mode")),
    };
    let pop_share_queue_num = form.optional_i32("pop_share_queue_num")?.unwrap_or(0);
    if pop_share_queue_num < 0 {
        return Err(argument_invalid("invalid POP share count"));
    }
    Ok(ReviewInput::Supervised(
        target(form)?,
        ReviewChange::Mode {
            topic: form.required_string("topic_name")?,
            group: form.required_string("group_name")?,
            replacement: RequestModeValue {
                mode,
                pop_share_queue_num,
            },
        },
    ))
}

fn config(facade: &TuiAdminFacade, form: &CommandFormState) -> Result<ReviewInput> {
    let target = target(form)?;
    let entries = form.key_value_map("entries")?;
    // The general form parser keeps the last occurrence. A reviewed write must
    // never hide an invalid value behind a second assignment to the same key.
    let assignments = form
        .raw_value("entries")
        .unwrap_or_default()
        .lines()
        .flat_map(|line| line.split(';'))
        .filter(|entry| !entry.trim().is_empty())
        .count();
    if assignments != entries.len() {
        return Err(argument_invalid("duplicate broker config key"));
    }
    let request = facade
        .broker_config_update_request(
            form.optional_string("broker_addr"),
            form.optional_string("cluster_name"),
            entries,
            form.bool_value("rollback_enabled")?,
        )
        .map_err(|_| argument_invalid("invalid broker config request"))?;

    let mut patch = BrokerMutationConfigPatch::default();
    let mut unsupported = false;
    for (key, value) in request.update_entries() {
        let value = value.as_str();
        match key.as_str() {
            "autoCreateTopicEnable" => patch.auto_create_topic_enable = Some(boolean(value)?),
            "autoCreateSubscriptionGroup" => patch.auto_create_subscription_group = Some(boolean(value)?),
            "brokerPermission" => patch.broker_permission = Some(number(value, 2..=7)?),
            "defaultTopicQueueNums" => patch.default_topic_queue_nums = Some(number(value, 1..=128)?),
            "messageIndexEnable" => patch.message_index_enable = Some(boolean(value)?),
            "traceTopicEnable" => patch.trace_topic_enable = Some(boolean(value)?),
            _ => unsupported = true,
        }
    }
    // Finish validating known keys before deciding. An unsupported neighbour
    // must never route an invalid supervised value to the direct write path.
    if unsupported {
        return Ok(ReviewInput::Unsupported(
            "Unsupported broker config key. The entire batch uses the legacy update.",
        ));
    }
    Ok(ReviewInput::Supervised(target, ReviewChange::Config(patch)))
}

fn boolean(value: &str) -> Result<bool> {
    value.parse().map_err(|_| argument_invalid("expected true or false"))
}

fn number(value: &str, range: RangeInclusive<u32>) -> Result<u32> {
    value
        .parse::<u32>()
        .ok()
        .filter(|n| range.contains(n) && n.to_string() == value)
        .ok_or_else(|| argument_invalid("invalid broker config number"))
}

fn offset(facade: &TuiAdminFacade, form: &CommandFormState) -> Result<ReviewInput> {
    let request = facade.reset_offset_by_time_request(
        form.required_string("group")?,
        form.required_string("topic")?,
        form.timestamp_millis("timestamp")?,
    )?;
    let timestamp = i64::try_from(request.timestamp()).map_err(|_| argument_invalid("timestamp exceeds i64"))?;
    Ok(ReviewInput::Supervised(
        ReviewTarget::TopicRoute,
        ReviewChange::Offset {
            topic: request.topic().to_string(),
            group: request.group().to_string(),
            timestamp,
            // The manual reset-by-time command has always used a non-forced reset.
            force: false,
        },
    ))
}

#[cfg(test)]
mod tests;
