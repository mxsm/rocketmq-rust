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

//! Opportunistically suggest a real pre-incident comparison. Never look
//! beyond the conventional private recording or open a live read session.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use chrono::{DateTime, SecondsFormat, Utc};
use futures::FutureExt;
use rocketmq_admin_core::named_context::NamedContext;

use super::{Archive, RecordedReads, Segment, Source};
use crate::next::Address;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::recording::Verb;
use crate::next::render::Cell;
use crate::next::verbs::diff::group;

const FLIGHT: &str = "flight.rmqrec";
// Limit implicit discovery, including an active writer's lock. Explicit
// replay and pack retain their own limits. Index once and visit each round
// at most once more, in reverse order, stopping at the last good baseline.
pub(super) const MAX_ENTRIES: usize = 128;
pub(super) const MAX_BYTES: u64 = 64 * 1024 * 1024;
pub(super) const MAX_ROUNDS: usize = 8192;
// Replay clones the target list and version for each evaluated round.
const MAX_HEADER_TEXT: usize = 64 * 1024;

/// Blocking local I/O. The caller must be outside async dispatch or on the
/// storage lane. Any failure leaves the normal diagnosis advice intact.
pub(in crate::next) fn incident_baseline(
    context: &NamedContext,
    group: &str,
    brokers: &BTreeSet<String>,
    started: i64,
) -> Option<String> {
    source(Path::new(FLIGHT), context, group, brokers, started)
}

fn source(
    path: &Path,
    context: &NamedContext,
    group: &str,
    disabled: &BTreeSet<String>,
    started: i64,
) -> Option<String> {
    let pins = context.request();
    // The suggested group diff charges three batches per Broker on
    // each side. Registered contexts already have the master inventory.
    if pins.masters().len() > DEFAULT_MAX_CALLS / 6
        || disabled.is_empty()
        || disabled.iter().any(|name| pins.master_address(name).is_none())
    {
        return None;
    }
    let mut archive = Archive::open_source(path, Source::IncidentHint).ok()?;
    let header = &archive.header;
    if header.environment.as_deref() != Some(context.name())
        || header.cluster != pins.cluster()
        || header.targets.len() > DEFAULT_MAX_CALLS
        || archive.segments.iter().any(|Segment { header, .. }| {
            header.cli_version.len() + header.targets.iter().map(String::len).sum::<usize>() > MAX_HEADER_TEXT
        })
    {
        return None;
    }
    let masters: BTreeMap<_, _> = pins
        .masters()
        .filter_map(|name| Some((name.to_owned(), pins.master_address(name)?.to_owned())))
        .collect();
    let address = format!("group/{group}").parse::<Address>().ok()?;
    let target = archive.target(&address).ok()??;
    if header.targets.get(target)?.parse::<Address>().ok()?.has_facet() {
        return None;
    }

    // Replay cuts on individual RPC timestamps. Using only the round start
    // can discard the configuration read or select a previous round. Do not
    // suggest an ambiguous cutoff between overlapping observations.
    if archive.frames.first()?.start <= 0 || archive.frames.windows(2).any(|pair| pair[0].last >= pair[1].start) {
        return None;
    }
    let request = serde_json::json!({"masters": &masters});
    for index in (0..archive.frames.len()).rev() {
        let at = archive.frames[index].last;
        // Rounds recorded with other masters are no baseline for these pins.
        if at >= started || archive.segment_header(index).ok()?.masters != masters {
            continue;
        }
        let sample = archive.sample(index).ok()?;
        // A normal replay may fall back to another target's matching
        // method. Require direct configuration evidence for this group.
        let mut configs = sample.calls.iter().filter(|call| {
            call["target"] == target && call["verb"] == "get" && call["q"] == "get_all_subscription_group"
        });
        let Some(config) = configs.next() else { continue };
        if configs.next().is_some()
            || config["req"] != request
            || config["ok"]["partial"].as_bool() != Some(false)
            || sample
                .calls
                .iter()
                .any(|call| call["t"].as_i64().is_none_or(|t| t < sample.t))
            || config["t"].as_i64()?.abs_diff(at) > archive.header.interval_ms.saturating_mul(2)
        {
            continue;
        }
        let mut reads = RecordedReads::new(archive.segment_header(index).ok()?.clone(), at);
        reads.include(sample).ok()?;
        reads.select(Some(target), Verb::Get);
        let mut scope = reads.scope(DEFAULT_MAX_CALLS).ok()?;
        // Project the same fields as diff. RecordedReads is an in-memory
        // index with no client and its futures resolve on the first poll.
        // Never block or spin on a pending read just to produce advice.
        let observed = group::observe(&mut reads, &mut scope, group, false).now_or_never()?;
        let Ok(rows) = reads.finish(observed) else { continue };
        if !scope.truncated
            && rows.iter().all(|row| !row.fields.values().any(|v| *v == Cell::Unknown))
            && disabled.iter().all(|name| {
                rows.iter().any(|row| {
                    row.broker_name() == Some(name.as_str())
                        && row.fields.get("consume_enabled") == Some(&Cell::Bool(true))
                })
            })
        {
            let time = DateTime::<Utc>::from_timestamp_millis(at)?.to_rfc3339_opts(SecondsFormat::Millis, true);
            return Some(format!("{FLIGHT}@{time}"));
        }
    }
    None
}
