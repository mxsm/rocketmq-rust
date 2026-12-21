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

//! Exact command-to-target mappings. No implicit "all clusters" fallback.

use super::{Check, CommandFormState, DoctorRequest, OperatorScope, INVALID, OUTSIDE};
use rocketmq_admin_core::client_adapter::services::operator::{OperatorMode, OperatorStep, OperatorTarget};
use rocketmq_admin_core::core::broker::canonical_remoting_endpoint;
use std::collections::BTreeSet;

pub(super) struct Selection {
    pub forms: Vec<CommandFormState>,
    pub steps: Vec<OperatorStep>,
    pub keep_output: bool,
}

impl Selection {
    fn new() -> Self {
        Self {
            forms: Vec::new(),
            steps: Vec::new(),
            keep_output: false,
        }
    }
    fn add(&mut self, form: &CommandFormState, targets: Vec<OperatorTarget>, mode: OperatorMode) {
        self.forms.push(form.clone());
        self.steps.push(OperatorStep { targets, mode });
    }
}

fn split(value: &str, delimiter: char) -> Check<Vec<&str>> {
    let values = value.split(delimiter).map(str::trim).collect::<Vec<_>>();
    if values.iter().any(|s| s.is_empty() || s.chars().any(char::is_control))
        || values.iter().collect::<BTreeSet<_>>().len() != values.len()
    {
        return Err(INVALID);
    }
    Ok(values)
}

pub(super) fn controllers(id: &str, form: &CommandFormState) -> Check<Vec<String>> {
    if !id.starts_with("controller.") {
        return Ok(Vec::new());
    }
    let raw = form.required_string("controller_address").map_err(|_| INVALID)?;
    let addresses = split(&raw, ';')?;
    if addresses.len() > 64 || (id != "controller.config.update" && addresses.len() != 1) {
        return Err(INVALID);
    }
    addresses
        .into_iter()
        .map(|s| canonical_remoting_endpoint(s).ok_or(INVALID))
        .collect()
}

pub(super) fn route(id: &str, form: &CommandFormState) -> Check<Option<String>> {
    let field = match id {
        "broker.clean_expired_cq" => return Ok(form.optional_string("topic")),
        "message.print" if form.optional_string("lmq_parent_topic").is_some() => "lmq_parent_topic",
        "lite.trigger_dispatch" => "parent_topic",
        "offset.clone_group" => {
            let source = form.required_string("src_group").map_err(|_| INVALID)?;
            return Ok(Some(rocketmq_model::common::mix_all::get_retry_topic(&source)));
        }
        "offset.reset_by_time_old"
        | "offset.skip_accumulated"
        | "producer.send_message"
        | "producer.check_message_send_rt"
        | "message.print"
        | "message.print_by_queue"
        | "message.consume"
        | "message.direct_consume"
        | "static_topic.update"
        | "static_topic.remap" => "topic",
        _ => return Ok(None),
    };
    form.required_string(field).map(Some).map_err(|_| INVALID)
}

pub(super) fn validate(pins: &DoctorRequest, id: &str, form: &CommandFormState) -> Check<()> {
    for key in ["cluster", "cluster_name"] {
        if form.optional_string(key).is_some_and(|v| v != pins.cluster()) {
            return Err(OUTSIDE);
        }
    }
    if form
        .optional_string("cluster_names")
        .is_some_and(|v| v != pins.cluster())
    {
        return Err(OUTSIDE);
    }
    if form
        .optional_string("broker_name")
        .is_some_and(|v| pins.master_address(&v).is_none())
    {
        return Err(OUTSIDE);
    }
    if let Some(names) = form.optional_string("broker_names") {
        for name in split(&names, ',')? {
            if pins.master_address(name).is_none() {
                return Err(OUTSIDE);
            }
        }
    }
    if let Some(address) = form.optional_string("broker_addr") {
        if form.optional_string("cluster_name").is_some() {
            return Err(INVALID);
        }
        if id != "broker.reset_master_flush_offset" && pins.master_name(&address).is_none() {
            return Err(OUTSIDE);
        }
    }
    if id == "producer.send_message" && form.bool_value("msg_trace_enable").map_err(|_| INVALID)? {
        return Err("Message tracing is unavailable for proposals. Turn off msg_trace_enable before sending.");
    }
    if matches!(id, "producer.send_message" | "message.consume") {
        let queue = form.optional_string("queue_id").is_some();
        if queue != form.optional_string("broker_name").is_some()
            || (!queue && form.optional_string("offset").is_some())
        {
            return Err(INVALID);
        }
    }
    if id == "topic.order_conf" {
        let config = form.optional_string("order_conf");
        if (form.enum_string("method").map_err(|_| INVALID)? == "put") != config.is_some() {
            return Err(INVALID);
        }
        if let Some(map) = config {
            let mut seen = BTreeSet::new();
            for pair in split(&map, ';')? {
                let (name, count) = pair.split_once(':').ok_or(INVALID)?;
                if !seen.insert(name)
                    || pins.master_address(name).is_none()
                    || count.parse::<u32>().ok().is_none_or(|n| n == 0)
                {
                    return Err(OUTSIDE);
                }
            }
        }
    }
    Ok(())
}

fn masters<'a>(names: impl Iterator<Item = &'a str>) -> Vec<OperatorTarget> {
    names.map(|name| OperatorTarget::Master(name.to_string())).collect()
}

fn direct(
    pins: &DoctorRequest,
    route: Option<&OperatorScope>,
    id: &str,
    form: &CommandFormState,
    selection: &mut Selection,
) -> Check<()> {
    let names = if let Some(endpoint) = form.optional_string("broker_addr") {
        let name = pins.master_name(&endpoint).ok_or(OUTSIDE)?;
        if route.is_some_and(|scope| scope.queue_counts(name).is_none()) {
            return Err(OUTSIDE);
        }
        vec![name]
    } else {
        if form.optional_string("cluster_name").is_none()
            && !matches!(
                id,
                "broker.clean_unused_topic" | "broker.clean_expired_cq" | "broker.delete_expired_commit_log"
            )
        {
            return Err(INVALID);
        }
        pins.masters()
            .filter(|name| route.is_none_or(|scope| scope.queue_counts(name).is_some()))
            .collect()
    };
    let mode = match id {
        "broker.clean_expired_cq" if form.bool_value("dry_run").map_err(|_| INVALID)? => OperatorMode::Preview,
        "broker.commit_log_read_ahead"
            if form.bool_value("show_only").map_err(|_| INVALID)?
                || (form.optional_string("mode").is_none()
                    && form.optional_string("read_ahead_size").is_none()
                    && !form.bool_value("enable").map_err(|_| INVALID)?
                    && !form.bool_value("disable").map_err(|_| INVALID)?) =>
        {
            OperatorMode::Observe
        }
        "broker.commit_log_read_ahead" | "consumer.update_subscription_group_list" => OperatorMode::Multiple,
        _ => OperatorMode::Single,
    };
    selection.keep_output = names.len() == 1 && matches!(mode, OperatorMode::Observe | OperatorMode::Preview);
    for name in names {
        let mut approved = form.clone();
        approved.set_value("cluster_name", String::new());
        approved.set_value("broker_addr", pins.master_address(name).ok_or(OUTSIDE)?.to_owned());
        selection.add(&approved, vec![OperatorTarget::Master(name.into())], mode);
    }
    Ok(())
}

pub(super) fn select(
    pins: &DoctorRequest,
    scope: &OperatorScope,
    id: &str,
    form: &CommandFormState,
    controllers: &[String],
) -> Check<Selection> {
    use OperatorMode::*;
    use OperatorTarget::*;
    let mut selection = Selection::new();
    let all = || masters(pins.masters());
    match id {
        "auth.user.create"
        | "auth.user.update"
        | "auth.user.delete"
        | "auth.acl.create"
        | "auth.acl.update"
        | "auth.acl.delete"
        | "broker.clean_expired_cq"
        | "broker.clean_unused_topic"
        | "broker.delete_expired_commit_log"
        | "broker.cold_data_flow_ctr_remove"
        | "broker.cold_data_flow_ctr_update"
        | "broker.commit_log_read_ahead"
        | "broker.switch_timer_engine"
        | "consumer.delete_subscription_group"
        | "consumer.update_subscription_group_list"
        | "export.metadata_rocksdb_rpc" => {
            let route = (id == "broker.clean_expired_cq" && form.optional_string("topic").is_some()).then_some(scope);
            direct(pins, route, id, form, &mut selection)?;
        }
        "auth.user.copy" | "auth.acl.copy" => {
            let dest = form.required_string("to_broker").map_err(|_| INVALID)?;
            selection.add(
                form,
                vec![Master(pins.master_name(&dest).ok_or(OUTSIDE)?.into())],
                Multiple,
            );
        }
        "broker.reset_master_flush_offset" => {
            let addr = form.required_string("broker_addr").map_err(|_| INVALID)?;
            scope.replica_name(&addr).ok_or(OUTSIDE)?;
            selection.add(
                form,
                vec![Replica(canonical_remoting_endpoint(&addr).ok_or(INVALID)?)],
                Single,
            );
        }
        "namesrv.config.update"
        | "namesrv.kv.update"
        | "namesrv.kv.delete"
        | "namesrv.write_perm.add"
        | "namesrv.write_perm.wipe"
        | "topic.order_conf" => {
            let read = form
                .optional_string("method")
                .is_some_and(|m| m.eq_ignore_ascii_case("get"));
            selection.add(form, vec![NameServer], if read { Observe } else { Single });
            selection.keep_output = read;
        }
        "controller.config.update" | "controller.metadata.clean" | "controller.elect_master" => {
            for (index, addr) in controllers.iter().enumerate() {
                let mut approved = form.clone();
                approved.set_value("controller_address", addr.clone());
                selection.add(&approved, vec![Controller(index)], Single);
            }
        }
        "topic.delete" => {
            let mut destinations = all();
            destinations.push(NameServer);
            let mut approved = form.clone();
            approved.set_value("cluster_name", pins.cluster().to_owned());
            selection.add(&approved, destinations, Single);
        }
        "topic.update_perm" => {
            let target = form.required_string("target").map_err(|_| INVALID)?;
            let names = match form.enum_string("target_type").map_err(|_| INVALID)?.as_str() {
                "broker" => vec![pins.master_name(&target).ok_or(OUTSIDE)?],
                "cluster" if target == pins.cluster() => pins.masters().collect(),
                _ => return Err(OUTSIDE),
            };
            for name in names {
                let mut approved = form.clone();
                approved.set_value("target_type", "broker".into());
                approved.set_value("target", pins.master_address(name).ok_or(OUTSIDE)?.to_owned());
                selection.add(&approved, vec![Master(name.into())], Single);
            }
        }
        "cluster.send_message_rt" => {
            let mut approved = form.clone();
            approved.set_value("cluster_name", pins.cluster().to_owned());
            selection.add(&approved, all(), Multiple);
            selection.keep_output = true;
        }
        "producer.send_message_status" => {
            let name = form.required_string("broker_name").map_err(|_| INVALID)?;
            selection.add(form, vec![Master(name)], Multiple);
            selection.keep_output = true;
        }
        "static_topic.update" | "static_topic.remap" => {
            let mut names = scope.route().map(str::to_owned).collect::<BTreeSet<_>>();
            if let Some(brokers) = form.optional_string("broker_names") {
                names.extend(split(&brokers, ',')?.into_iter().map(str::to_owned));
            }
            if form.optional_string("cluster_names").is_some() {
                names.extend(pins.masters().map(str::to_owned));
            }
            selection.add(form, names.into_iter().map(Master).collect(), Multiple);
        }
        "export.metadata_rocksdb" | "message.dump_compaction_log" => {
            selection.add(form, vec![Local], Observe);
            selection.keep_output = true;
        }
        "export.metrics" | "export.metadata" | "export.configs" | "export.pop_record" => {
            let mut targets = if let Some(address) = form.optional_string("broker_addr") {
                vec![Master(pins.master_name(&address).ok_or(OUTSIDE)?.into())]
            } else {
                if form.optional_string("cluster_name").is_none() {
                    return Err(INVALID);
                }
                all()
            };
            if form.optional_string("output_path").is_some() {
                targets.push(Local);
            }
            let write = id == "export.pop_record" && !form.bool_value("dry_run").map_err(|_| INVALID)?;
            let mode = if write {
                Single
            } else if id == "export.pop_record" {
                Preview
            } else {
                Observe
            };
            selection.add(form, targets, mode);
            selection.keep_output = true;
        }
        "offset.clone_group"
        | "offset.reset_by_time_old"
        | "offset.skip_accumulated"
        | "producer.send_message"
        | "producer.check_message_send_rt"
        | "lite.trigger_dispatch"
        | "message.print"
        | "message.print_by_queue"
        | "message.consume"
        | "message.direct_consume" => {
            let targets = if let Some(name) = form.optional_string("broker_name") {
                let (read, write) = scope.queue_counts(&name).ok_or(OUTSIDE)?;
                let count = if id == "producer.send_message" { write } else { read };
                if form
                    .optional_u32("queue_id")
                    .map_err(|_| INVALID)?
                    .is_some_and(|q| q >= count)
                {
                    return Err(OUTSIDE);
                }
                vec![Master(name)]
            } else {
                masters(scope.route())
            };
            let mode = match id {
                "message.consume" | "message.print" | "message.print_by_queue" => Observe,
                "producer.send_message" | "producer.check_message_send_rt" | "message.direct_consume" => RoutedSend,
                _ => Multiple,
            };
            selection.add(form, targets, mode);
            selection.keep_output = mode == Observe || id == "producer.check_message_send_rt";
        }
        _ => return Err(INVALID),
    }
    Ok(selection)
}

pub(super) fn items(id: &str, form: &CommandFormState, lines: &mut Vec<String>) -> Check<()> {
    for field in [
        "usernames",
        "subjects",
        "group_names",
        "broker_names",
        "broker_controller_ids",
        "config_types",
        "resources",
        "actions",
        "order_conf",
    ] {
        let Some(raw) = form.optional_string(field) else {
            continue;
        };
        let items = split(
            &raw,
            if matches!(field, "order_conf" | "broker_controller_ids" | "config_types") {
                ';'
            } else {
                ','
            },
        )?;
        if items.len() > 64 {
            return Err(INVALID);
        }
        lines.push(format!("{field} ({})", items.len()));
        for (index, item) in items.iter().enumerate() {
            lines.push(format!("  {}. {item}", index + 1));
        }
    }
    match id {
        "consumer.delete_subscription_group" => {
            lines.push("Delete the group on each listed broker. Retry and dead-letter topics will be kept.".into());
        }
        "broker.reset_master_flush_offset" => lines.push("Target is a verified replica.".into()),
        "producer.send_message_status" => {
            let count = form.number_u64("count").map_err(|_| INVALID)?;
            let total = count.checked_add(1).ok_or(INVALID)?;
            lines.push(format!(
                "Messages · {total} total = 1 warm-up (16 bytes) + {count} measured"
            ));
        }
        "cluster.send_message_rt" => {
            let count = form.number_u64("amount").map_err(|_| INVALID)?;
            lines.push(format!("Messages · {count} per broker, including warm-up"));
        }
        "producer.check_message_send_rt" => {
            let count = form.number_u64("amount").map_err(|_| INVALID)?;
            lines.push(format!("Messages · {count} total, including warm-up"));
        }
        "offset.clone_group" => lines.push(format!("Source group route · {}", route(id, form)?.ok_or(INVALID)?)),
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
