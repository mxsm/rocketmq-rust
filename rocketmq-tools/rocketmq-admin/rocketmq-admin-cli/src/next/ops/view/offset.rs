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

//! A missing receipt permits a pinned observation only. Even an exact
//! match to the requested position cannot establish which client moved it.

use rocketmq_admin_core::read_client_adapter::offset_plan::PlanError;

use super::*;
use crate::next::ops::offsets::{State, state};
use crate::next::plan::{OffsetAction, offset_identity};
use crate::next::query::open_session;
use crate::rocketmq_cli::interrupt;

pub(super) fn observe(
    runtime: RuntimeConfig,
    target: &Target,
    action: &OffsetAction,
    max_calls: usize,
) -> Result<Option<OffsetPositions>, QueryError> {
    let Target::Registered(context) = target else {
        return Ok(None);
    };
    let result = with_preview_client(runtime, |client| async move {
        let Ok(mut session) = open_session(client, target).await else {
            return Ok(None);
        };
        let observation = session
            .observe_offset_positions(context.request(), &action.group, &action.topic, max_calls, interrupt())
            .await;
        Box::pin(session.shutdown()).await;
        match observation {
            Ok(now) if offset_identity(now.route_fingerprint(), now.rows()).as_ref().ok() == Some(&action.identity) => {
                Ok(Some(now))
            }
            Err(PlanError::Budget { .. }) => Err(QueryError::Budget),
            _ => Ok(None),
        }
    });
    result.unwrap_or(Ok(None))
}

pub(super) fn rows(
    entry: &Entry,
    action: &OffsetAction,
    positions: Option<&OffsetPositions>,
    make_row: impl Fn(&str, &str) -> Record,
    report: &mut Report,
    text: &mut String,
) {
    let live: BTreeMap<_, _> = positions
        .into_iter()
        .flat_map(OffsetPositions::rows)
        .filter(|q| q.blocker.is_none())
        .filter_map(|q| Some(((q.broker.as_str(), q.queue_id), q.current?)))
        .collect();
    for (i, queue) in action.rows.iter().enumerate() {
        let result = entry.result.as_ref().and_then(|r| r.queues.get(i));
        let status = result.and_then(state).unwrap_or(State::Unknown);
        let name = queue.broker_name.as_str();
        let mut row = make_row(name, status.label());
        row.set("field", "offset");
        row.set("topic", action.topic.as_str());
        row.set("queue_id", queue.queue_id);
        row.set("before", queue.current_offset.to_string());
        row.set("target", queue.planned_offset.to_string());
        row.set("applied", result.and_then(|r| r.applied));
        let _ = write!(
            text,
            "  {name}  queue {}  {} -> {}  {}",
            queue.queue_id,
            queue.current_offset,
            queue.planned_offset,
            status.label()
        );
        if let Some(result) = result {
            if let Some(offset) = result.observed_offset {
                row.set("observed", offset.to_string());
                let _ = write!(text, "  observed {offset}");
            }
            match status {
                State::Unknown => report.unresolved(
                    name,
                    "No write reply. Read the current offsets before replanning.".into(),
                ),
                State::Unverified => report.unresolved(name, "The acknowledged write could not be verified.".into()),
                State::Verified | State::Unchanged | State::NotSent | State::Conflict => {}
            }
        } else {
            let current = live.get(&(name, queue.queue_id)).copied();
            row.set("now", current.map(|n| n.to_string()));
            let _ = write!(text, "  now {}", Cell::from(current));
        }
        text.push('\n');
        report.push(row);
    }
}
