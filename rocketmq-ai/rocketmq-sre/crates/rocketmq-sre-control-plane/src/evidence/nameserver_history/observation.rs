// Copyright 2023 The RocketMQ Rust Authors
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

use super::*;
use rocketmq_sre_contracts::{EvidenceContent, EvidenceSnapshot};
use rocketmq_sre_core::diagnostics::packs::{NamesrvComparisonState, assess_namesrv_route_observation};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Serialize)]
pub(super) struct Peer {
    peer_id: String,
    state: &'static str,
    generation: Option<String>,
    published_at: Option<DateTime<Utc>>,
    sampled_at: Option<DateTime<Utc>>,
    oldest_broker_refresh_at: Option<DateTime<Utc>>,
    newest_broker_refresh_at: Option<DateTime<Utc>>,
    broker_endpoints: Option<u16>,
    #[serde(skip)]
    instance: Option<String>,
}
#[derive(Serialize)]
pub(super) struct Point {
    pub(super) evidence_id: EvidenceId,
    observed_at: DateTime<Utc>,
    comparison: &'static str,
    peers: Vec<Peer>,
}

pub(super) struct Capture {
    pub(super) point: Point,
    signature: String,
    domain: String,
    valid: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    instance: String,
    generation: u64,
    published_at_ms: i64,
    sampled_at_ms: i64,
    oldest_broker_refresh_ms: i64,
    newest_broker_refresh_ms: i64,
    broker_endpoints: u16,
}

fn time(value: &Value) -> Option<DateTime<Utc>> {
    value.as_str()?.parse().ok()
}

fn origin(route: &Value) -> Option<Origin> {
    if route["status"] != "found" {
        return None;
    }
    let sample: Origin = serde_json::from_value(route.get("source_origin_v1")?.clone()).ok()?;
    let digest = sample.instance.strip_prefix("sha256:")?;
    let start = time(&route["started_at"])?;
    let end = time(&route["finished_at"])?;
    // Generation time comes from the NameServer. Bound its clock against the actual RPC interval.
    if digest.len() != 64
        || !digest.bytes().all(|c| c.is_ascii_hexdigit())
        || sample.generation == 0
        || !(1..=256).contains(&sample.broker_endpoints)
        || sample.published_at_ms <= 0
        || sample.published_at_ms > sample.sampled_at_ms
        || sample.oldest_broker_refresh_ms <= 0
        || sample.oldest_broker_refresh_ms > sample.newest_broker_refresh_ms
        || sample.newest_broker_refresh_ms > sample.sampled_at_ms
        || sample.sampled_at_ms < start.timestamp_millis() - 5000
        || sample.sampled_at_ms > end.timestamp_millis() + 5000
    {
        return None;
    }
    Some(sample)
}

pub(super) fn project(snapshot: &EvidenceSnapshot, start: DateTime<Utc>, end: DateTime<Utc>) -> Option<Capture> {
    let EvidenceContent::Inline(value) = &snapshot.content else {
        return None;
    };
    let acquired = time(&value["collection_started_at"])?;
    if acquired < start || snapshot.observed_at > end {
        return None;
    }
    let observation = assess_namesrv_route_observation(snapshot, snapshot.observed_at.timestamp_millis()).ok()?;
    let configuration = &value["configuration"];
    let domain = rocketmq_sre_contracts::canonical_sha256(&(configuration, snapshot.cluster_id)).ok()?;
    let signature = observation.comparison_fingerprint().ok()?;
    let rounds = value["rounds"].as_array()?;
    let mut captures: BTreeMap<String, Vec<Option<Origin>>> = BTreeMap::new();
    for round in rounds {
        for peer in round["peers"].as_array()? {
            captures
                .entry(peer["peer_id"].as_str()?.to_owned())
                .or_default()
                .push(origin(&peer["route"]));
        }
    }
    let mut valid = observation.timing_eligible && observation.state != NamesrvComparisonState::Incomparable;
    let mut peers = Vec::new();
    for (peer_id, pair) in captures {
        let mut state = "unknown";
        let mut final_sample = None;
        if let [Some(a), Some(b)] = pair.as_slice()
            && a.instance == b.instance
            && a.generation <= b.generation
            && a.sampled_at_ms <= b.sampled_at_ms
        {
            state = if a.generation == b.generation {
                "observed"
            } else {
                "changed"
            };
            final_sample = Some(b);
        }
        valid &= final_sample.is_some();
        peers.push(Peer {
            peer_id,
            state,
            generation: final_sample.map(|s| s.generation.to_string()),
            instance: final_sample.map(|s| s.instance.clone()),
            published_at: final_sample.and_then(|s| DateTime::from_timestamp_millis(s.published_at_ms)),
            sampled_at: final_sample.and_then(|s| DateTime::from_timestamp_millis(s.sampled_at_ms)),
            oldest_broker_refresh_at: final_sample
                .and_then(|s| DateTime::from_timestamp_millis(s.oldest_broker_refresh_ms)),
            newest_broker_refresh_at: final_sample
                .and_then(|s| DateTime::from_timestamp_millis(s.newest_broker_refresh_ms)),
            broker_endpoints: final_sample.map(|s| s.broker_endpoints),
        });
    }
    Some(Capture {
        point: Point {
            evidence_id: snapshot.evidence_id,
            observed_at: snapshot.observed_at,
            comparison: observation.state.as_str(),
            peers,
        },
        signature,
        domain,
        valid,
    })
}

pub(super) fn classify(captures: &[Capture]) -> &'static str {
    let Some(first) = captures.first() else {
        return "no_observations";
    };
    if captures.iter().any(|c| !c.valid || c.domain != first.domain) {
        return "incomplete";
    }
    for pair in captures.windows(2) {
        let left = &pair[0].point.peers;
        let right = &pair[1].point.peers;
        if left.len() != right.len()
            || left.iter().zip(right).any(|(a, b)| {
                a.peer_id != b.peer_id
                    || a.instance != b.instance
                    || a.generation.as_ref().and_then(|g| g.parse::<u64>().ok())
                        > b.generation.as_ref().and_then(|g| g.parse::<u64>().ok())
            })
        {
            return "incomplete";
        }
    }
    if captures
        .iter()
        .any(|c| c.signature != first.signature || c.point.comparison == "transient_change_observed")
    {
        return "transient_change";
    }
    if first.point.comparison == "stable_observed_difference" {
        "stable_difference"
    } else {
        "equal"
    }
}
