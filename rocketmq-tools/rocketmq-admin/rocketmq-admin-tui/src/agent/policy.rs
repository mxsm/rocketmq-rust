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

//! Explicit classifications for the TUI command catalog.

use self::CommandClass::{ApprovalRequired, DirectRead, PendingRedaction, UserOnly};
use crate::commands::{CommandSpec, RiskLevel};

// Classification belongs to the TUI. Exercise it in default catalog tests
// without pulling the optional wire protocol into manual builds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CommandClass {
    DirectRead,
    ApprovalRequired,
    PendingRedaction,
    UserOnly,
}

// Keep one entry per exact ID. A manual Safe command can still write files,
// retrieve message bodies or return data that needs a dedicated projection.
const CLASSIFICATIONS: &[(&str, CommandClass)] = &[
    ("auth.acl.copy", UserOnly),
    ("auth.acl.create", UserOnly),
    ("auth.acl.delete", UserOnly),
    ("auth.acl.get", PendingRedaction),
    ("auth.acl.list", PendingRedaction),
    ("auth.acl.update", UserOnly),
    ("auth.user.copy", UserOnly),
    ("auth.user.create", UserOnly),
    ("auth.user.delete", UserOnly),
    ("auth.user.get", PendingRedaction),
    ("auth.user.list", PendingRedaction),
    ("auth.user.update", UserOnly),
    ("broker.clean_expired_cq", UserOnly),
    ("broker.clean_unused_topic", UserOnly),
    ("broker.cold_data_flow_ctr_info", DirectRead),
    ("broker.cold_data_flow_ctr_remove", UserOnly),
    ("broker.cold_data_flow_ctr_update", UserOnly),
    ("broker.commit_log_read_ahead", UserOnly),
    ("broker.config.query", PendingRedaction),
    ("broker.config.update_apply", UserOnly),
    ("broker.config.update_plan", PendingRedaction),
    ("broker.consume_stats", DirectRead),
    ("broker.delete_expired_commit_log", UserOnly),
    ("broker.epoch", DirectRead),
    ("broker.reset_master_flush_offset", UserOnly),
    ("broker.runtime_stats", DirectRead),
    ("broker.switch_timer_engine", UserOnly),
    ("cluster.broker_names", DirectRead),
    ("cluster.list", DirectRead),
    ("cluster.send_message_rt", UserOnly),
    ("connection.consumer", PendingRedaction),
    ("connection.producer", PendingRedaction),
    ("consumer.config", DirectRead),
    ("consumer.delete_subscription_group", UserOnly),
    ("consumer.progress", DirectRead),
    ("consumer.running_info", PendingRedaction),
    ("consumer.set_consume_mode", UserOnly),
    ("consumer.start_monitoring", ApprovalRequired),
    ("consumer.update_subscription_group", UserOnly),
    ("consumer.update_subscription_group_list", UserOnly),
    ("controller.config.query", PendingRedaction),
    ("controller.config.update", UserOnly),
    ("controller.elect_master", UserOnly),
    ("controller.metadata.clean", UserOnly),
    ("controller.metadata.query", DirectRead),
    ("diagnose.lag", DirectRead),
    ("doctor", DirectRead),
    ("export.configs", UserOnly),
    ("export.metadata", UserOnly),
    ("export.metadata_rocksdb", UserOnly),
    ("export.metadata_rocksdb_rpc", UserOnly),
    ("export.metrics", UserOnly),
    ("export.pop_record", UserOnly),
    ("ha.status", DirectRead),
    ("ha.sync_state_set", DirectRead),
    ("inspect.message", DirectRead),
    ("lite.broker_info", DirectRead),
    ("lite.client_info", PendingRedaction),
    ("lite.group_info", DirectRead),
    ("lite.parent_topic_info", DirectRead),
    ("lite.topic_info", DirectRead),
    ("lite.trigger_dispatch", UserOnly),
    ("message.consume", UserOnly),
    ("message.decode_id", PendingRedaction),
    ("message.direct_consume", UserOnly),
    ("message.dump_compaction_log", UserOnly),
    ("message.print", UserOnly),
    ("message.print_by_queue", UserOnly),
    ("message.query_by_id", PendingRedaction),
    ("message.query_by_key", PendingRedaction),
    ("message.query_by_offset", PendingRedaction),
    ("message.query_by_unique_key", PendingRedaction),
    ("message.query_trace_by_id", PendingRedaction),
    ("message.track_by_id", DirectRead),
    ("namesrv.config.query", PendingRedaction),
    ("namesrv.config.update", UserOnly),
    ("namesrv.kv.delete", UserOnly),
    ("namesrv.kv.update", UserOnly),
    ("namesrv.write_perm.add", UserOnly),
    ("namesrv.write_perm.wipe", UserOnly),
    ("offset.clone_group", UserOnly),
    ("offset.consumer_status", DirectRead),
    ("offset.reset_by_time", UserOnly),
    ("offset.reset_by_time_old", UserOnly),
    ("offset.skip_accumulated", UserOnly),
    ("plan.offset", DirectRead),
    ("producer.check_message_send_rt", UserOnly),
    ("producer.info", PendingRedaction),
    ("producer.send_message", UserOnly),
    ("producer.send_message_status", UserOnly),
    ("queue.consume_queue", DirectRead),
    ("queue.rocksdb_cq_progress", DirectRead),
    ("static_topic.remap", UserOnly),
    ("static_topic.update", UserOnly),
    ("stats.all", ApprovalRequired),
    ("topic.allocate_mq", DirectRead),
    ("topic.cluster", DirectRead),
    ("topic.delete", UserOnly),
    ("topic.list", DirectRead),
    ("topic.order_conf", UserOnly),
    ("topic.route", DirectRead),
    ("topic.status", DirectRead),
    ("topic.update", UserOnly),
    ("watch.lag", DirectRead),
    ("topic.update_perm", UserOnly),
];

#[cfg(feature = "agent-control")]
pub(crate) fn can_propose(command: &CommandSpec, trial: bool) -> bool {
    // No broadened access on pairing alone, even to Safe local-file commands.
    let enabled = if command.id == "topic.update" {
        command.risk_level == RiskLevel::Mutating
    } else {
        trial && command.id.parse::<rocketmq_tui_protocol::ProposalCommand>().is_ok()
    };
    enabled && classify(command.id, CLASSIFICATIONS) == Some(UserOnly)
}

/// Dangerous commands an agent may propose in a trial window, counted from
/// the live catalog so the pairing review cannot drift from the policy.
#[cfg(feature = "agent-control")]
pub(crate) fn trial_dangerous_proposals() -> usize {
    static COUNT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *COUNT.get_or_init(|| {
        crate::commands::command_catalog()
            .iter()
            .filter(|command| command.risk_level == RiskLevel::Dangerous && can_propose(command, true))
            .count()
    })
}

fn classify(id: &str, rules: &[(&str, CommandClass)]) -> Option<CommandClass> {
    let mut matches = rules.iter().filter(|(candidate, _)| *candidate == id);
    let &(_, class) = matches.next()?;
    // Ambiguous rules deny access even if both rows specify the same class.
    matches.next().is_none().then_some(class)
}

pub(super) fn query_class(command: &CommandSpec, exposed: &[&str]) -> Option<CommandClass> {
    if !exposed.contains(&command.id) {
        return None;
    }
    match command.risk_level {
        RiskLevel::Safe => {}
        RiskLevel::Mutating | RiskLevel::Dangerous => return None,
    }
    match classify(command.id, CLASSIFICATIONS)? {
        class @ (DirectRead | ApprovalRequired) => Some(class),
        PendingRedaction | UserOnly => None,
    }
}

#[cfg(test)]
mod tests;
