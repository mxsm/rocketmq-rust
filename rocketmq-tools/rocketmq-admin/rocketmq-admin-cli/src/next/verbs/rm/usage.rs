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

//! Fresh, pinned deletion evidence. Only logical group names, counts and
//! absolute timestamps can reach a review, never client IDs or RPC details.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, SecondsFormat};
use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::topic_observation::{
    MAX_TOPIC_STATS_ROWS, QueryTopicStatsRequest, QueryTopicStatsResult,
};
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;
use serde::Serialize;

use crate::next::address::{Address, Object};
use crate::next::reads::{Error, HealthInventory, Reads, Scope, Source};
use crate::next::render::{Cell, Report};
use crate::next::verbs::refs;

const TEN_MINUTES_MS: i64 = 10 * 60 * 1_000;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Group {
    clients: Option<u64>,
    online: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_commit: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::next) struct Usage {
    groups: BTreeMap<String, Group>,
    last_write: Option<i64>,
    recent_write: bool,
    unknown: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    producers: Option<&'static str>,
}

/// Use the same references as `refs` on every registered master. The caller
/// supplies max(read, write) per Topic host from its own configuration reads.
/// A consumer group has no Topic queue counts or producer/write check.
pub(in crate::next) async fn inspect(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    address: &Address,
    expected_queues: &BTreeMap<String, u32>,
) -> Result<Usage, Error> {
    if !matches!(scope.health, HealthInventory::Registered) || scope.source != Source::Live || scope.masters.is_empty()
    {
        return Err(Error::InventoryChanged);
    }
    let mut usage = Usage::empty();
    match address.object() {
        Object::Topic(topic) => {
            // Producers register a group, never the Topic they write. This
            // limitation is always visible but is not itself a failed read.
            usage.producers = Some("unknown");
            match refs::run(reads, scope, address).await {
                Ok(report) => usage.subscribers(report),
                // The NameServer inventory may lag a freshly created Topic.
                // It cannot disprove the caller's pinned configuration.
                Err(Error::Unavailable(_) | Error::Missing(_)) => usage.unknown = true,
                Err(error) => return Err(error),
            }
            let request = QueryTopicStatsRequest::try_new(&scope.cluster, topic, MAX_TOPIC_STATS_ROWS)
                .map_err(|_| Error::Usage("Invalid Topic selector."))?;
            scope.charge(scope.masters.len())?;
            match reads.query_topic_stats_pinned(&request, &scope.masters).await {
                Ok(stats) => {
                    scope.truncated |= stats.data.truncated;
                    usage.writes(topic, stats, expected_queues, scope.now_millis);
                }
                Err(_) => usage.unknown = true,
            }
        }
        Object::Group(name) => match refs::group_evidence(reads, scope, name).await {
            Ok((configs, connections)) => {
                usage.unknown = configs.keys().ne(scope.masters.keys()) || connections.partial;
                let count = connections.clients.len() as u64;
                usage.groups.insert(
                    name.clone(),
                    Group {
                        clients: (!connections.partial).then_some(count),
                        online: (!connections.partial || count > 0).then_some(count > 0),
                        last_commit: None,
                    },
                );
            }
            Err(Error::Unavailable(_)) => usage.unknown = true,
            Err(error) => return Err(error),
        },
        _ => return Err(Error::Usage("Check usage on a Topic or consumer group.")),
    }
    usage.unknown |= scope.truncated;
    Ok(usage)
}

impl Usage {
    fn empty() -> Self {
        Self {
            groups: BTreeMap::new(),
            last_write: None,
            recent_write: false,
            unknown: false,
            producers: None,
        }
    }

    pub(in crate::next) fn unknown(&self) -> bool {
        self.unknown
    }

    // Record which risks the operator actually reviewed. A moving timestamp
    // alone must not make an explicit in-use override impossible to confirm.
    pub(super) fn binding(&self) -> Result<crate::next::plan::Digest, Error> {
        let groups = self
            .groups
            .iter()
            .map(|(name, g)| (name, g.clients, g.online))
            .collect::<Vec<_>>();
        crate::next::plan::Digest::of(&(self.unknown, self.recent_write, groups))
    }

    pub(in crate::next) fn in_use(&self) -> bool {
        self.unknown() || self.recent_write || self.groups.values().any(|group| group.online != Some(false))
    }

    fn subscribers(&mut self, report: Report) {
        self.unknown |= report.has_unknown();
        for row in report.rows {
            let Some(name) = row
                .address
                .strip_prefix("group/")
                .filter(|name| validate_subscription_group_name(name).is_ok())
            else {
                self.unknown = true;
                continue;
            };
            let clients = match row.fields.get("clients") {
                Some(Cell::Unsigned(count)) => Some(*count),
                _ => None,
            };
            let online = match row.fields.get("online") {
                Some(Cell::Bool(value)) => Some(*value),
                _ => None,
            };
            self.unknown |= clients.is_none() || clients.map(|n| n > 0) != online;
            let last_commit = match row.fields.get("last_commit") {
                Some(Cell::Integer(time)) if *time > 0 => Some(*time),
                _ => None,
            };
            self.groups.insert(
                name.to_owned(),
                Group {
                    clients,
                    online,
                    last_commit,
                },
            );
        }
    }

    fn writes(
        &mut self,
        topic: &str,
        stats: AdminQueryResult<QueryTopicStatsResult>,
        expected: &BTreeMap<String, u32>,
        now: i64,
    ) {
        let data = stats.data;
        if data.topic != topic || now <= 0 {
            self.unknown = true;
            return;
        }
        self.unknown |= stats.partial
            || !stats.source_failures.is_empty()
            || data.truncated
            || data.queue_count != data.queues.len()
            || expected.is_empty()
            || expected.values().any(|count| *count == 0);
        // Pinned stats can legitimately omit an absent Topic. Require each
        // queue observed in the configuration, including all empty queues.
        let mut seen = BTreeSet::new();
        for row in &data.queues {
            let known = expected
                .get(&row.broker_name)
                .is_some_and(|&count| u32::try_from(row.queue_id).is_ok_and(|id| id < count));
            if !known
                || !seen.insert((&row.broker_name, row.queue_id))
                || row.min_offset < 0
                || row.max_offset < row.min_offset
                || (row.max_offset - row.min_offset) as u64 != row.message_count
            {
                self.unknown = true;
                continue;
            }
            let time = row.last_update_timestamp;
            if row.max_offset == 0 && time == 0 {
                continue;
            }
            if row.max_offset == 0 || time <= 0 || time > now {
                self.unknown = true;
                continue;
            }
            self.last_write = self.last_write.max(Some(time));
            self.recent_write |= now - time <= TEN_MINUTES_MS;
        }
        self.unknown |= seen.len() as u64 != expected.values().map(|&n| u64::from(n)).sum::<u64>();
    }
}

fn instant(millis: i64) -> String {
    DateTime::from_timestamp_millis(millis).map_or_else(
        || format!("{millis} Unix ms"),
        |time| time.to_rfc3339_opts(SecondsFormat::Millis, true),
    )
}

impl fmt::Display for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (name, group) in &self.groups {
            write!(f, "  Group      group/{name}  ")?;
            match (group.online, group.clients) {
                (Some(false), Some(0)) => write!(f, "offline")?,
                (Some(true), Some(count)) => write!(f, "{count} client(s) online")?,
                (Some(true), None) => write!(f, "online, client count unknown")?,
                _ => write!(f, "clients unknown")?,
            }
            if let Some(time) = group.last_commit {
                write!(f, "  last committed message at {}", instant(time))?;
            }
            writeln!(f)?;
        }
        if let Some(producers) = self.producers {
            match self.last_write {
                Some(time) if self.recent_write => writeln!(f, "  Last write {} (within 10 minutes)", instant(time))?,
                Some(time) => writeln!(f, "  Last write {}", instant(time))?,
                None if self.unknown => writeln!(f, "  Last write unknown")?,
                None => writeln!(f, "  Last write none")?,
            }
            writeln!(
                f,
                "  Producers  {producers}. Brokers do not record which Topic a producer writes."
            )?;
        }
        if self.unknown {
            writeln!(f, "  Usage      unknown (incomplete evidence)")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::core::topic_observation::TopicStatsQueueRow;

    use super::*;
    use crate::next::render::Record;

    const NOW: i64 = 1_800_000_000_000;
    type Stats = AdminQueryResult<QueryTopicStatsResult>;

    fn queue(broker: &str, id: i32, time: i64) -> TopicStatsQueueRow {
        TopicStatsQueueRow {
            broker_name: broker.into(),
            queue_id: id,
            min_offset: 0,
            max_offset: i64::from(time > 0),
            message_count: u64::from(time > 0),
            last_update_timestamp: time,
        }
    }

    fn stats(time: i64) -> Stats {
        AdminQueryResult::complete(QueryTopicStatsResult {
            topic: "Orders".into(),
            queues: vec![queue("a", 0, 0), queue("b", 0, 0), queue("b", 1, time)],
            queue_count: 3,
            total_message_count: u64::from(time > 0),
            truncated: false,
        })
    }

    fn inspect_stats(stats: Stats) -> Usage {
        let mut usage = Usage::empty();
        usage.producers = Some("unknown");
        let hosts = BTreeMap::from([("a".to_owned(), 1), ("b".to_owned(), 2)]);
        usage.writes("Orders", stats, &hosts, NOW);
        usage
    }

    #[test]
    fn empty_and_idle_topics_differ_from_incomplete_observations() {
        let empty = inspect_stats(stats(0));
        assert!(!empty.in_use());
        assert!(empty.to_string().contains("Producers  unknown"));
        assert_eq!(serde_json::to_value(&empty).unwrap()["producers"], "unknown");

        let idle = inspect_stats(stats(NOW - TEN_MINUTES_MS - 1));
        assert!(!idle.in_use());
        let mut active = stats(NOW - TEN_MINUTES_MS);
        active.data.queues[0] = queue("a", 0, NOW - TEN_MINUTES_MS - 1);
        active.data.total_message_count = 2;
        let active = inspect_stats(active);
        assert!(active.in_use() && active.recent_write && !active.unknown());
        assert_eq!(active.last_write, Some(NOW - TEN_MINUTES_MS));
        assert_ne!(idle, active);
    }

    #[test]
    fn a_missing_or_invalid_queue_never_proves_an_idle_topic() {
        let cases: [fn(&mut Stats); 8] = [
            |s| s.partial = true,
            |s| s.data.truncated = true,
            |s| {
                s.data.queues.pop();
                s.data.queue_count -= 1;
            },
            |s| s.data.queues[2].queue_id = 0,
            |s| s.data.queues[2].broker_name = "unexpected".into(),
            |s| s.data.queues[2].last_update_timestamp = 0,
            |s| s.data.queues[2].last_update_timestamp = NOW + 1,
            |s| s.data.topic = "Other".into(),
        ];
        for change in cases {
            let mut sample = stats(NOW - TEN_MINUTES_MS - 1);
            change(&mut sample);
            let usage = inspect_stats(sample);
            assert!(usage.in_use() && usage.unknown());
        }
    }

    #[test]
    fn subscribers_expose_counts_but_never_private_fields_or_diagnostics() {
        let mut usage = inspect_stats(stats(0));
        let mut report = Report::default();
        let mut row = Record::new("group/readers");
        row.set("clients", 2_u64);
        row.set("online", true);
        row.set("client_id", "private-client-marker");
        row.set("last_commit", NOW);
        report.push(row);
        usage.subscribers(report);
        assert!(usage.in_use() && !usage.unknown());
        let summary = serde_json::to_string(&usage).unwrap();
        assert_eq!(usage.groups["readers"].clients, Some(2));
        assert!(!summary.contains("private-client-marker"));
        assert!(!usage.to_string().contains("private-client-marker"));

        let mut usage = inspect_stats(stats(0));
        let mut report = Report::default();
        report.unknown("private-error-marker");
        usage.subscribers(report);
        assert!(usage.in_use() && usage.unknown());
        assert!(!serde_json::to_string(&usage).unwrap().contains("private-error-marker"));
        assert!(!usage.to_string().contains("private-error-marker"));
    }
}
