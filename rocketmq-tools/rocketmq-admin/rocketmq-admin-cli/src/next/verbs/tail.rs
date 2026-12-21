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

//! Inspect one queue without a consumer group. Use the same pinned masters
//! used for its offset lookups. No metadata from the client enters a recording.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::Arc;

use clap::Args;
use rocketmq_admin_core::core::message::{MessageTailQueryAdmin, TailMessage, TailRequest};
use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::queue::QueueRef;
use rocketmq_admin_core::core::topic_observation::{
    MAX_TOPIC_OBSERVATION_TARGETS, MAX_TOPIC_STATS_ROWS, QueryTopicStatsRequest, QueryTopicStatsResult,
    TopicObservationQueryAdmin, TopicStatsQueueRow,
};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_runtime::RuntimeConfig;

use crate::next::Address;
use crate::next::address::Object;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::query::{open_session, resolve_scope};
use crate::next::reads::{Error, Scope};
use crate::next::recording::time::Moment;
use crate::next::render::{self, Format, Identity, Record, Report};
use crate::next::target::{Target, TargetOptions};
use crate::rocketmq_cli::with_preview_client;

type Masters = BTreeMap<String, String>;

const INVALID_STATS: Error = Error::Unavailable("Cannot select a queue from incomplete or invalid Topic statistics.");
const INVALID_PAGE: Error = Error::Unavailable("Invalid queue index or stored message.");

#[derive(Args)]
pub(in crate::next) struct Tail {
    /// Topic or exact queue to sample.
    #[arg(value_name = "ADDRESS")]
    address: Address,
    /// Restrict a Topic to one logical Broker.
    #[arg(long, value_name = "NAME")]
    broker: Option<String>,
    /// Restrict a Topic to one queue ID. Use --broker if the ID is ambiguous.
    #[arg(long, value_name = "ID", value_parser = clap::value_parser!(i32).range(0..))]
    queue: Option<i32>,
    /// Start at this queue offset. Defaults to the newest batch.
    #[arg(long, value_parser = clap::value_parser!(i64).range(0..), conflicts_with_all = ["from", "to"])]
    offset: Option<i64>,
    /// Maximum number of messages to inspect on this queue.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=32))]
    limit: u32,
    /// Show stored bodies as UTF-8 or hex for binary and compressed data.
    #[arg(long)]
    body: bool,
    /// First storage time, inclusive. Use local HH:MM[:SS], a zoned timestamp or -10m.
    #[arg(long, value_name = "TIME", allow_hyphen_values = true)]
    from: Option<String>,
    /// Last storage time, inclusive. Accepts the same formats as --from.
    #[arg(long, value_name = "TIME", allow_hyphen_values = true)]
    to: Option<String>,
    /// Budget for discovery, statistics, time lookups, one index call and one call per message.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    /// Render the result as a table or JSON.
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
    #[command(flatten)]
    target: TargetOptions,
}

struct Selection<'a> {
    topic: &'a str,
    broker: Option<&'a str>,
    queue_id: Option<i32>,
    from: Option<i64>,
    to: Option<i64>,
}

impl Tail {
    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let selection = self.selection(chrono::Utc::now().timestamp_millis())?;
        let target = self.target.live(Some(&self.address)).map_err(Error::Target)?;
        let (identity, mut report) = with_preview_client(runtime, |client| self.execute(client, &target, &selection))
            .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
        report.finish(None)?;
        Ok(render::output("tail", self.output, &identity, report, false))
    }

    fn selection(&self, now: i64) -> Result<Selection<'_>, Error> {
        if self.max_calls == 0 {
            return Err(Error::Budget);
        }
        let (topic, broker, queue_id) = match (self.address.object(), self.address.facet()) {
            (Object::Topic(topic), None) => (topic.as_str(), self.broker.as_deref(), self.queue),
            (Object::Queue(_), None) if self.broker.is_some() || self.queue.is_some() => {
                return Err(Error::Usage("A queue address already identifies a Broker and queue."));
            }
            (Object::Queue(queue), None) => (
                queue.topic.as_str(),
                Some(queue.broker_name.as_str()),
                Some(queue.queue_id),
            ),
            _ => return Err(Error::Usage("Use tail topic/NAME or tail queue/NAME@BROKER:ID.")),
        };
        if let Some(name) = broker {
            let parsed = format!("broker/{name}").parse::<Address>();
            if !matches!(parsed.as_ref().map(Address::object), Ok(Object::Broker { name: parsed, id: None }) if parsed == name)
            {
                return Err(Error::Usage("Use a logical Broker name without an ID."));
            }
        }
        let time = |input: &str| Moment::parse(input)?.resolve(now, now);
        let from = self.from.as_deref().map(time).transpose()?;
        let to = self.to.as_deref().map(time).transpose()?;
        if from.is_some_and(|value| value < 0)
            || to.is_some_and(|value| value < 0)
            || matches!((from, to), (Some(a), Some(b)) if a > b)
        {
            return Err(Error::Usage(
                "Use nonnegative storage times with --from at or before --to.",
            ));
        }
        Ok(Selection {
            topic,
            broker,
            queue_id,
            from,
            to,
        })
    }

    async fn execute(
        &self,
        client: Arc<ClientRuntime>,
        target: &Target,
        selection: &Selection<'_>,
    ) -> Result<(Identity, Report), Error> {
        let mut session = open_session(client, target).await?;
        let result = Box::pin(async {
            let (identity, mut scope) =
                resolve_scope(&mut session, target, &self.target, self.max_calls, false).await?;
            let report = self.read(&mut session, &mut scope, selection).await?;
            Ok((identity, report))
        })
        .await;
        Box::pin(session.shutdown()).await;
        result
    }

    async fn read(
        &self,
        session: &mut (impl TopicObservationQueryAdmin + MessageTailQueryAdmin),
        scope: &mut Scope,
        selection: &Selection<'_>,
    ) -> Result<Report, Error> {
        let masters = selection.masters(&scope.masters)?;
        let request = QueryTopicStatsRequest::try_new(&scope.cluster, selection.topic, MAX_TOPIC_STATS_ROWS)
            .map_err(|_| Error::Usage("Invalid Topic selector."))?;
        scope.charge(masters.len())?;
        let stats = session
            .query_topic_stats_pinned(&request, &masters)
            .await
            .map_err(|_| INVALID_STATS)?;
        let row = selection.choose(&masters, stats)?;
        let mut report = Report::default();
        if row.min_offset == row.max_offset {
            return Ok(report);
        }
        let queue = QueueRef {
            topic: selection.topic.to_owned(),
            broker_name: row.broker_name,
            queue_id: row.queue_id,
        };
        let (lower, end) = selection
            .bounds(
                session,
                scope,
                &queue,
                &masters,
                row.max_offset,
                row.last_update_timestamp,
            )
            .await?;
        let Some((start, limit)) = self.range(row.min_offset, end, lower)? else {
            return Ok(report);
        };
        let request = TailRequest::try_new(queue.clone(), start, limit, self.body).map_err(|_| INVALID_PAGE)?;
        // Reserve the entire read before asking for the index.
        scope.charge(1 + limit as usize)?;
        let messages = session.inspect_tail_pinned(&request, &masters).await.map_err(|_| {
            Error::Unavailable("Cannot inspect the requested range. Check retention or try a smaller limit.")
        })?;
        if messages.len() != limit as usize {
            return Err(INVALID_PAGE);
        }
        for message in messages {
            if message.offset >= start && message.offset < end && selection.includes(message.stored_at) {
                report.push(record(&queue, &message, self.body)?);
            }
        }
        Ok(report)
    }

    // Queue maxima are exclusive. An explicit offset is never advanced
    // silently past expired messages, even if retention moved during a read.
    fn range(&self, min: i64, end: i64, lower: Option<i64>) -> Result<Option<(i64, u32)>, Error> {
        if self.offset.is_some_and(|offset| offset < min) {
            return Err(Error::Missing("The requested offset is no longer retained."));
        }
        let start = self
            .offset
            .or(lower)
            .unwrap_or_else(|| end.saturating_sub(i64::from(self.limit)))
            .max(min);
        if start >= end {
            return Ok(None);
        }
        let count = (end - start).min(i64::from(self.limit)) as u32;
        Ok(Some((start, count)))
    }
}

impl Selection<'_> {
    fn includes(&self, time: i64) -> bool {
        self.from.is_none_or(|from| time >= from) && self.to.is_none_or(|to| time <= to)
    }

    fn masters(&self, pins: &Masters) -> Result<Masters, Error> {
        match self.broker {
            Some(name) => {
                let endpoint = pins.get(name).ok_or(Error::Missing("Broker not found."))?;
                Ok([(name.to_owned(), endpoint.clone())].into())
            }
            None if pins.len() > MAX_TOPIC_OBSERVATION_TARGETS => {
                Err(Error::Usage("Use --broker to narrow the Topic statistics query."))
            }
            None => Ok(pins.clone()),
        }
    }

    fn choose(
        &self,
        masters: &Masters,
        stats: AdminQueryResult<QueryTopicStatsResult>,
    ) -> Result<TopicStatsQueueRow, Error> {
        let data = stats.data;
        if stats.partial
            || !stats.source_failures.is_empty()
            || data.truncated
            || data.topic != self.topic
            || data.queue_count != data.queues.len()
        {
            return Err(INVALID_STATS);
        }
        let mut seen = BTreeSet::new();
        let mut selected: Option<&TopicStatsQueueRow> = None;
        for row in &data.queues {
            if !masters.contains_key(&row.broker_name)
                || row.queue_id < 0
                || row.min_offset < 0
                || row.max_offset < row.min_offset
                || !seen.insert((&row.broker_name, row.queue_id))
            {
                return Err(INVALID_STATS);
            }
            if self.broker.is_some_and(|name| name != row.broker_name)
                || self.queue_id.is_some_and(|id| id != row.queue_id)
            {
                continue;
            }
            if selected.is_some() && self.queue_id.is_some() && self.broker.is_none() {
                return Err(Error::Usage("Several Brokers have this queue ID. Specify --broker."));
            }
            if selected.is_none_or(|prior| (&row.broker_name, row.queue_id) < (&prior.broker_name, prior.queue_id)) {
                selected = Some(row);
            }
        }
        selected.cloned().ok_or(Error::Missing("Queue not found."))
    }

    async fn bounds(
        &self,
        session: &mut impl MessageTailQueryAdmin,
        scope: &mut Scope,
        queue: &QueueRef,
        masters: &Masters,
        max: i64,
        latest: i64,
    ) -> Result<(Option<i64>, i64), Error> {
        let lower = if let Some(from) = self.from {
            Some(lookup(session, scope, queue, masters, from).await?)
        } else {
            None
        };
        // Lower-bound lookup at the next millisecond includes every message
        // stored at the requested upper bound. A search past the last stored
        // message can return its offset rather than the exclusive queue end.
        let end = match self.to {
            Some(to) if latest <= 0 || latest > to => {
                let next = to.checked_add(1).ok_or(Error::Usage("Invalid end time."))?;
                lookup(session, scope, queue, masters, next).await?.min(max)
            }
            _ => max,
        };
        Ok((lower, end))
    }
}

async fn lookup(
    session: &mut impl MessageTailQueryAdmin,
    scope: &mut Scope,
    queue: &QueueRef,
    masters: &Masters,
    at: i64,
) -> Result<i64, Error> {
    scope.charge(1)?;
    session
        .tail_offset_pinned(queue, at, masters)
        .await
        .map_err(|_| Error::Unavailable("Cannot resolve a queue offset for the requested time."))
}

fn record(queue: &QueueRef, message: &TailMessage, include_body: bool) -> Result<Record, Error> {
    let mut row = Record::new(format!(
        "msg/{}@{}:{}#{}",
        queue.topic, queue.broker_name, queue.queue_id, message.offset
    ));
    row.set("topic", queue.topic.as_str());
    row.set("broker", queue.broker_name.as_str());
    row.set("queue_id", queue.queue_id);
    row.set("offset", message.offset);
    row.set("stored_at", message.stored_at);
    row.set("size", message.size);
    if include_body {
        row.set(
            "body",
            display_body(message.body.as_deref().ok_or(INVALID_PAGE)?, message.compressed),
        );
    }
    Ok(row)
}

fn display_body(bytes: &[u8], compressed: bool) -> String {
    if !compressed && let Ok(text) = std::str::from_utf8(bytes) {
        let mut visible = String::with_capacity(text.len());
        for ch in text.chars() {
            if ch.is_control() {
                visible.extend(ch.escape_default());
            } else {
                visible.push(ch);
            }
        }
        visible
    } else {
        let mut hex = String::from("hex:");
        for byte in bytes {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    }
}
