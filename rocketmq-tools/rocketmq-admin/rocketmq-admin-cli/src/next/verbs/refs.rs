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

//! Connections between a topic, its consumer groups and their clients.

use rocketmq_admin_core::core::consumer::GroupConfigTables;
use rocketmq_admin_core::core::consumer_observation::ConsumerProgressQueueRow;
use rocketmq_admin_core::core::topic_observation::QueryTopicSubscribersRequest;
use rocketmq_model::common::mix_all::{get_dlq_topic, get_retry_topic};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{clients, queues};
use crate::next::address::{Address, Object};
use crate::next::reads::{self, Error, Reads, Scope};
use crate::next::render::{Cell, Record, Report};

pub(in crate::next) async fn run(reads: &mut dyn Reads, scope: &mut Scope, address: &Address) -> Result<Report, Error> {
    match address.object() {
        Object::Topic(name) => topic(reads, scope, name).await,
        Object::Group(name) => group(reads, scope, name).await,
        _ => Err(Error::Usage("Use refs topic/<name> or refs group/<name>.")),
    }
}

async fn topic(reads: &mut dyn Reads, scope: &mut Scope, topic: &str) -> Result<Report, Error> {
    let brokers = scope.masters.len();
    scope.ensure(1 + brokers)?;
    let snapshot = reads::inventory(reads, scope).await?;
    if !snapshot.topics.contains(topic) {
        return Err(Error::Missing("Topic not found."));
    }
    let mut report = Report::default();
    report.next(vec!["get".into(), format!("topic/{topic}")]);
    let request =
        QueryTopicSubscribersRequest::try_new(&scope.cluster, topic).map_err(|_| Error::Usage("Invalid topic."))?;
    scope.charge(brokers)?;
    let Ok(subscribers) = reads.query_topic_subscribers_pinned(&request, &scope.masters).await else {
        report.unknown(format!("Unavailable subscribers for topic/{topic}"));
        return Ok(report);
    };
    scope.truncated |= subscribers.data.truncated;
    if subscribers.partial || subscribers.data.truncated {
        report.unknown(format!("Incomplete subscribers for topic/{topic}"));
    }
    let groups = subscribers.data.consumer_groups;
    if groups.is_empty() {
        return Ok(report);
    }

    // A subscriber can be stale. Consult the entire group inventory before
    // any per-group read, even if the topic returned only one group.
    let mut inventory = snapshot.groups;
    if groups.iter().any(|name| !inventory.contains(name)) {
        // Configured subscribers can predate their retry topic. Share a
        // single batch across all such groups, including idle consumers.
        scope.charge(brokers)?;
        if let Ok(configs) = reads.get_all_subscription_group(&scope.masters).await {
            for table in configs.data.into_values() {
                inventory.extend(table.into_keys());
            }
        }
    }
    let present = groups.iter().filter(|name| inventory.contains(*name)).count();
    let batch = present
        .checked_mul(brokers)
        .and_then(|calls| calls.checked_mul(2))
        .ok_or(Error::Budget)?;
    scope.ensure(batch)?;
    for group in groups {
        if validate_subscription_group_name(&group).is_err() {
            report.unknown(format!("Invalid subscriber identity for topic/{topic}"));
            continue;
        }
        let mut row = Record::new(format!("group/{group}"));
        row.set("last_commit_source", "committed_message_store_timestamp");
        if !inventory.contains(&group) {
            // Preserve positive evidence of the relation without attempting
            // a read on a group whose current existence is unverified.
            report.unknown(format!("Unverified subscriber group/{group}"));
            row.set("clients", Cell::Unknown);
            row.set("online", Cell::Unknown);
            row.set("last_commit", Cell::Unknown);
            report.push(row);
            continue;
        }
        let connections = clients::connections(reads, scope, &group).await?;
        let count = connections.clients.len();
        row.set("clients", (!connections.partial).then_some(count as u64));
        // One positive observation proves online status even if other
        // Brokers were unreachable. Proving offline requires all of them.
        row.set("online", (!connections.partial || count > 0).then_some(count > 0));
        if connections.partial {
            report.unknown(format!("Incomplete connections for group/{group}"));
        }
        let commit = match queues::progress(reads, scope, &group).await {
            Ok(progress) if !progress.partial && !progress.data.truncated => last_commit(topic, &progress.data.queues),
            Ok(_) | Err(Error::Unavailable(_)) => Cell::Unknown,
            Err(error) => return Err(error),
        };
        if matches!(commit, Cell::Unknown) {
            report.unknown(format!("Incomplete progress for group/{group}"));
        }
        row.set("last_commit", commit);
        report.push(row);
    }
    Ok(report)
}

// ConsumeStats reports the message store timestamp at consumer_offset - 1.
// An untouched queue has no committed message and cannot obscure another queue.
fn last_commit(topic: &str, queues: &[ConsumerProgressQueueRow]) -> Cell {
    let mut latest = None;
    for queue in queues.iter().filter(|q| q.topic == topic) {
        if queue.consumer_offset == 0 {
            continue;
        }
        if queue.consumer_offset < 0 || queue.last_timestamp <= 0 {
            return Cell::Unknown;
        }
        latest = latest.max(Some(queue.last_timestamp));
    }
    latest.map_or(Cell::Null, Cell::from)
}

/// Prove membership before reading live clients. An offline group's optional
/// subscription list can be absent even when every connection read succeeded.
pub(super) async fn group_evidence(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
) -> Result<(GroupConfigTables, clients::Connections), Error> {
    scope.ensure(scope.masters.len().saturating_mul(2))?;
    let configs = reads::group_tables(reads, scope, group).await?;
    let evidence = clients::connections(reads, scope, group).await?;
    Ok((configs, evidence))
}

async fn group(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<Report, Error> {
    let (configs, evidence) = group_evidence(reads, scope, group).await?;
    let mut report = Report::default();
    if configs.len() != scope.masters.len() {
        report.unknown(format!("Incomplete configuration for group/{group}"));
    }
    for mut client in evidence.records(group) {
        client.set("relation", "client");
        report.push(client);
    }
    if evidence.partial {
        report.unknown(format!("Incomplete connections for group/{group}"));
    }
    let mut subscriptions = evidence.subscriptions;
    if subscriptions.is_empty() {
        // Idle groups have no live subscription table. The bulk query can
        // recover configured topics without triggering group creation.
        for config in configs.values().filter_map(|t| t.get(group)) {
            if let Some(names) = &config.topics {
                subscriptions.extend(names.iter().cloned());
            } else {
                report.unknown(format!("Incomplete subscriptions for group/{group}"));
            }
        }
    }
    let retry = get_retry_topic(group);
    let dlq = get_dlq_topic(group);
    subscriptions.remove(&retry);
    subscriptions.remove(&dlq);
    for name in subscriptions {
        link(&mut report, name, "subscription");
    }
    // These two links are conventional destinations. No existence or
    // message count is inferred from their names.
    link(&mut report, retry, "retry");
    link(&mut report, dlq, "dead_letter");
    report.next(vec![
        "ls".into(),
        "clients".into(),
        "--on".into(),
        format!("group/{group}"),
    ]);
    Ok(report)
}

fn link(report: &mut Report, topic: String, relation: &'static str) {
    // A valid group can exceed 255 bytes once the retry or DLQ prefix is added.
    // Keep valid links and client evidence when one destination cannot be addressed.
    if !TopicValidator::validate_topic(&topic).valid() {
        report.unknown(format!("Unaddressable {relation} topic"));
        return;
    }
    let mut row = Record::new(format!("topic/{topic}"));
    row.set("relation", relation);
    report.push(row);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_group_keeps_both_system_topic_links() {
        let name = "a".repeat(121);
        assert!(format!("group/{name}").parse::<Address>().is_ok());
        let mut report = Report::default();
        link(&mut report, get_retry_topic(&name), "retry");
        link(&mut report, get_dlq_topic(&name), "dead_letter");
        report.finish(None).unwrap();
        assert!(!report.has_unknown());
        assert_eq!(report.rows.len(), 2);
        assert_eq!(report.rows[0].address, format!("topic/%RETRY%{name}"));
        assert_eq!(report.rows[1].address, format!("topic/%DLQ%{name}"));
    }

    #[test]
    fn an_overlong_retry_topic_does_not_discard_the_dlq_link() {
        // The retry topic is 256 bytes, while the DLQ topic is 254.
        let name = "a".repeat(249);
        assert!(format!("group/{name}").parse::<Address>().is_ok());
        let mut report = Report::default();
        link(&mut report, get_retry_topic(&name), "retry");
        link(&mut report, get_dlq_topic(&name), "dead_letter");
        report.finish(None).unwrap();
        assert!(report.has_unknown());
        assert_eq!(report.rows.len(), 1);
        assert_eq!(report.rows[0].address, format!("topic/%DLQ%{name}"));
    }

    fn queue(topic: &str, broker: &str, timestamp: i64) -> ConsumerProgressQueueRow {
        ConsumerProgressQueueRow {
            topic: topic.into(),
            broker_name: broker.into(),
            queue_id: 0,
            broker_offset: 1,
            consumer_offset: 1,
            pull_offset: 1,
            lag: 0,
            inflight: 0,
            last_timestamp: timestamp,
        }
    }

    #[test]
    fn latest_commit_is_scoped_to_the_requested_topic_across_all_brokers() {
        let rows = [
            queue("Orders", "a", 11),
            queue("Other", "a", 23),
            queue("Orders", "b", 19),
        ];
        assert_eq!(last_commit("Orders", &rows), Cell::from(19_i64));
        let mut idle = queue("Orders", "c", 0);
        idle.consumer_offset = 0;
        assert_eq!(last_commit("Orders", std::slice::from_ref(&idle)), Cell::Null);
        assert_eq!(
            last_commit("Orders", &[idle, queue("Orders", "b", 19)]),
            Cell::from(19_i64)
        );
        assert!(matches!(last_commit("Missing", &rows), Cell::Null));
        assert!(matches!(
            last_commit("Orders", &[queue("Orders", "a", 0)]),
            Cell::Unknown
        ));
    }
}
