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

//! Direct lookups use the same logical names and source evidence as `ls`.

pub(in crate::next) mod message;
mod topic;

use std::collections::BTreeSet;

use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_model::common::topic::TopicValidator;

use super::{brokers, clients, groups};
use crate::next::address::{Address, Message, Object};
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Record, Report};

pub(in crate::next) fn validate(address: &Address, on: Option<&Address>) -> Result<(), Error> {
    if let Some(on) = on
        && (!matches!((address.object(), on.object()), (Object::Client(_), Object::Group(_))) || on.has_facet())
    {
        return Err(Error::Usage("Only get client/<id> accepts --on group/<name>."));
    }
    match (address.object(), address.facet()) {
        (Object::Message(Message::Id(id)), None) => message::physical_source(id).map(|_| ()),
        (Object::Group(_), None | Some("config"))
        | (
            Object::Topic(_) | Object::Broker { .. } | Object::Queue(_) | Object::Client(_) | Object::Message(_),
            None,
        ) => Ok(()),
        _ => Err(Error::Usage(
            "Use a topic, group, broker, queue, client or msg address with get.",
        )),
    }
}

pub(in crate::next) async fn run(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    address: &Address,
    on: Option<&Address>,
) -> Result<Report, Error> {
    select(reads, scope, address, on, None).await
}

pub(super) async fn select(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    address: &Address,
    on: Option<&Address>,
    fields: Option<&BTreeSet<String>>,
) -> Result<Report, Error> {
    let requested = |name: &str| fields.is_none_or(|fields| fields.contains(name));
    match address.object() {
        Object::Topic(name) => topic::get(reads, scope, name, fields).await,
        Object::Queue(queue) => topic::queue(reads, scope, queue).await,
        Object::Group(name) => group(reads, scope, name, fields).await,
        Object::Broker { name, id } => brokers::get_broker(reads, scope, name, *id).await,
        Object::Client(id) => {
            client(
                reads,
                scope,
                id,
                on,
                requested("queues") || requested("version") || requested("topics"),
            )
            .await
        }
        Object::Message(selector) => message::get(reads, scope, selector).await,
        _ => Err(Error::Usage("Unsupported get address.")),
    }
}

// Diff needs each broker's typed values before equal rows are collapsed for display.
pub(super) async fn topic_rows(reads: &mut dyn Reads, scope: &mut Scope, name: &str) -> Result<Vec<Record>, Error> {
    let (_, mut rows) = topic::observe(reads, scope, name, None).await?;
    let mut missing: BTreeSet<_> = scope.masters.keys().map(String::as_str).collect();
    for row in &rows {
        if let Some(broker) = row.broker_name() {
            missing.remove(broker);
        }
    }
    for broker in missing {
        let mut absent = Record::new(format!("topic/{name}")).broker(broker);
        absent.set("configured", false);
        rows.push(absent);
    }
    Ok(rows)
}

async fn group(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
    fields: Option<&BTreeSet<String>>,
) -> Result<Report, Error> {
    let mut report = Report::default();
    let strict = fields.is_some_and(|names| names.contains("consume_enabled"));
    if strict {
        if fields.is_some_and(|names| {
            names
                .iter()
                .all(|name| matches!(name.as_str(), "configured" | "consume_enabled"))
        }) {
            let flags = groups::enablement(reads, scope, group, None).await?;
            let rows = flags
                .into_iter()
                .map(|(name, enabled)| {
                    let mut row = Record::new(format!("group/{group}")).broker(name);
                    row.set("configured", enabled.is_some());
                    row.set("consume_enabled", enabled);
                    row
                })
                .collect();
            report.merge(rows);
            return Ok(report);
        }
        scope.ensure(scope.masters.len().checked_mul(2).ok_or(Error::Budget)?)?;
    }
    let tables = reads::group_tables(reads, scope, group).await?;
    if strict {
        groups::enablement(reads, scope, group, Some(&tables)).await?;
    }
    let mut rows = Vec::new();
    for name in scope.masters.keys() {
        let mut row = Record::new(format!("group/{group}")).broker(name);
        match tables.get(name) {
            Some(table) => {
                row.set("configured", table.contains_key(group));
                if let Some(config) = table.get(group) {
                    group_config(&mut row, config);
                }
            }
            None => {
                row.set("configured", None::<bool>);
                report.unknown(format!("Group configuration unavailable on {name}"));
            }
        }
        if let Some(fields) = fields {
            row.retain_fields(|field| fields.contains(field));
        }
        rows.push(row);
    }
    report.merge(rows);
    report.next(vec!["refs".into(), format!("group/{group}")]);
    Ok(report)
}

pub(super) fn group_config(row: &mut Record, state: &GroupConfigSummary) {
    row.set("consume_enabled", state.consume_enabled);
    row.set("consume_from_min", state.consume_from_min_enable);
    row.set("broadcast", state.consume_broadcast_enable);
    row.set("orderly", state.consume_message_orderly);
    row.set("timeout_minutes", state.consume_timeout_minutes);
    row.set("retry_max_times", state.retry_max_times);
    row.set("retry_queues", state.retry_queue_nums);
    row.set("broker_id", state.broker_id);
    row.set("slow_consumer_broker_id", state.which_broker_when_consume_slowly);
    row.set("notify_consumer_ids_changed", state.notify_consumer_ids_changed_enable);
    row.set("group_sys_flag", state.group_sys_flag);
}

async fn client(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    id: &str,
    on: Option<&Address>,
    with_runtime: bool,
) -> Result<Report, Error> {
    let groups = if let Some(Object::Group(group)) = on.map(Address::object) {
        reads::require_group(reads, scope, group).await?;
        BTreeSet::from([group.clone()])
    } else {
        reads::groups(reads, scope).await?
    };
    // A pasted client address may be shared by several groups. Find each
    // membership independently and use a confirmed connection for the relay.
    let connection_calls = groups.len().checked_mul(scope.masters.len()).ok_or(Error::Budget)?;
    scope.ensure(connection_calls).map_err(|error| {
        if on.is_some() {
            error
        } else {
            Error::Usage(
                "Client lookup exceeds --max-calls. Try 'get client/<id> --on group/<name>' or raise the budget.",
            )
        }
    })?;
    let mut report = Report::default();
    let mut partial = false;
    let mut found = false;
    for group in groups {
        let connections = clients::connections(reads, scope, &group).await?;
        if connections.partial {
            report.unknown(format!("Incomplete connections for group/{group}"));
            partial = true;
        }
        let Some(broker) = connections.clients.get(id) else {
            continue;
        };
        let mut row = Record::new(format!("client/{id}"));
        row.set("group", group.clone());
        row.set("online", true);
        if !with_runtime {
            report.push(row);
            found = true;
            continue;
        }
        let runtime = clients::runtime(reads, scope, &group, broker, id).await?;
        let topics = runtime.as_ref().filter(|r| !r.truncated).and_then(|r| {
            r.subscriptions
                .iter()
                .map(|s| {
                    TopicValidator::validate_topic(&s.topic)
                        .valid()
                        .then(|| s.topic.clone())
                })
                .collect::<Option<BTreeSet<_>>>()
        });
        if topics.is_none() {
            report.unknown(format!("Incomplete client runtime for group/{group}"));
        }
        row.set("topics", topics.map(|names| names.into_iter().collect::<Vec<_>>()));
        row.set("queues", runtime.as_ref().map(|r| r.queue_count as u64));
        row.set("version", runtime.as_ref().and_then(|r| r.client_version.as_deref()));
        report.push(row);
        if !found {
            report.next(vec!["get".into(), format!("group/{group}")]);
            found = true;
        }
    }
    if !found && !partial {
        return Err(Error::Missing("Connected consumer client not found."));
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_configuration_is_the_only_selectable_facet() {
        assert!(validate(&"group/orders/config".parse().unwrap(), None).is_ok());
        assert!(validate(&"group/orders/dlq".parse().unwrap(), None).is_err());
        assert!(validate(&"topic/Orders/route".parse().unwrap(), None).is_err());
    }

    #[test]
    fn only_clients_accept_a_plain_group_scope() {
        let client = "client/host@orders".parse().unwrap();
        let group = "group/orders".parse().unwrap();
        let config = "group/orders/config".parse().unwrap();
        assert!(validate(&client, Some(&group)).is_ok());
        assert!(validate(&client, Some(&config)).is_err());
        assert!(validate(&group, Some(&group)).is_err());
    }
}
