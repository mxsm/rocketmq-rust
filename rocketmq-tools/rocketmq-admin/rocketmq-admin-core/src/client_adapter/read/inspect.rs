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

//! Single-window message inspection. Raw message identifiers stay inside
//! the session, including while the caller chooses between candidates.

use std::future::Future;
use std::time::Duration;

use rocketmq_client_rust::{DefaultMQAdminExt, MessageIndexQuery, MessageMetadataRead};
use rocketmq_protocol::common::message::message_decoder::decode_message_id;
use tokio::time::Instant;

use super::{AdminError, AdminResult, DoctorRequest, ReadAdminSession};
use crate::consumer_observation::sample::{
    routing,
    source::{classify, Read, Source},
};
use crate::core::consumer_observation::{QueueSampleRequest, SampleFailureKind as Failure};
use crate::core::message_index::{FindMessagesByKeyRequest, MessageKeyMatch, MAX_MESSAGE_KEY_MATCHES};
use crate::message_index::metadata;

#[path = "inspect/evidence.rs"]
mod evidence;
pub use evidence::{Commit, Subscription, Trace};

/// The caller chooses an index explicitly. A hexadecimal business key
/// remains a business key even if it resembles an offset message ID.
pub enum Lookup {
    Key(String),
    UniqueId(String),
    PhysicalId(String),
}

/// A bounded inspection request. Intentionally does not implement Debug.
pub struct InspectionRequest {
    scope: QueueSampleRequest,
    group: Option<String>,
    lookup: Lookup,
    physical: Option<(String, i64)>,
    window_ms: i64,
}

impl InspectionRequest {
    /// # Errors
    /// Rejects invalid scopes, non-single-token identifiers, windows outside
    /// 1s..=24h, and physical IDs outside the pinned master set.
    pub fn try_new(
        pins: &DoctorRequest,
        topic: &str,
        lookup: Lookup,
        group: Option<String>,
        since: Duration,
    ) -> AdminResult<Self> {
        let scope = QueueSampleRequest::try_new(pins.cluster(), group.as_deref().unwrap_or("unused"), topic, 1)?;
        let invalid = || AdminError::invalid_argument("lookup", "invalid message inspection selection");
        let window_ms = i64::try_from(since.as_millis()).map_err(|_| invalid())?;
        let value = match &lookup {
            Lookup::Key(value) | Lookup::UniqueId(value) | Lookup::PhysicalId(value) => value,
        };
        if since.subsec_nanos() != 0 || window_ms < 1000 || value.trim() != value {
            return Err(invalid());
        }
        FindMessagesByKeyRequest::try_new(pins.cluster(), topic, value, 0, window_ms)?;
        let physical = if let Lookup::PhysicalId(value) = &lookup {
            let id = decode_message_id(value).map_err(|_| invalid())?;
            let address = id.address.to_string();
            if id.offset < 0 || !pins.pins().values().any(|p| p == &address) {
                return Err(invalid());
            }
            Some((address, id.offset))
        } else {
            None
        };
        Ok(Self {
            scope,
            group,
            lookup,
            physical,
            window_ms,
        })
    }

    pub fn topic(&self) -> &str {
        self.scope.topic()
    }
    pub fn group(&self) -> Option<&str> {
        self.group.as_deref()
    }
    pub fn since_seconds(&self) -> u64 {
        (self.window_ms / 1000) as u64
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub broker: String,
    pub queue: i32,
    pub offset: u64,
    pub stored_at_ms: i64,
}

/// Only an explicit one-based selection in the current list can request
/// more evidence. ListOnly performs no reads after candidate discovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Choice {
    ListOnly,
    Select(usize),
    Cancelled,
    Invalid,
    InputFailed,
    OutputClosed,
}

#[derive(Debug)]
pub struct InspectionFailure {
    pub target: String,
    pub stage: &'static str,
    pub kind: Failure,
}

/// A masked result. Source coverage counts business index or physical reads,
/// separately from selected-queue and trace evidence.
#[derive(Debug, Default)]
pub struct Inspection {
    pub candidates: Vec<Candidate>,
    pub expected: Option<usize>,
    pub observed: usize,
    pub truncated: bool,
    pub missing: bool,
    pub choice: Option<Choice>,
    pub commit: Option<Commit>,
    pub subscription: Option<Subscription>,
    pub trace: Option<Trace>,
    pub trace_records: usize,
    pub trace_truncated: bool,
    pub failures: Vec<InspectionFailure>,
    pub failure_count: usize,
}

impl Inspection {
    fn fail(&mut self, target: &str, stage: &'static str, kind: Failure) {
        self.failure_count += 1;
        // Keep a terminal permission or cancellation error even if many
        // earlier index reads failed.
        if self.failures.len() == 16 {
            if !terminal(kind) {
                return;
            }
            self.failures.pop();
        }
        self.failures.push(InspectionFailure {
            target: target.to_owned(),
            stage,
            kind,
        });
    }
}

fn terminal(kind: Failure) -> bool {
    matches!(kind, Failure::Denied | Failure::Cancelled)
}

impl ReadAdminSession {
    /// Inspect a single verified topic. The picker receives only masked
    /// metadata, at most once. Never calls the legacy automatic selection,
    /// direct delivery, or payload export paths.
    ///
    /// # Errors
    /// Returns an error for a closed or mismatched session. Discovery and
    /// broker failures are recorded in the bounded report.
    pub async fn inspect_message<F: Future<Output = Choice>>(
        &mut self,
        pins: &DoctorRequest,
        request: &InspectionRequest,
        choose: impl FnOnce(Vec<Candidate>) -> F,
        cancelled: impl Future<Output = ()>,
    ) -> AdminResult<Inspection> {
        self.check_queue_targets(pins, &request.scope)?;
        let mut report = Inspection::default();
        let mut cancel = std::pin::pin!(cancelled);
        let client = &self.inner;
        let ns = pins.nameserver();
        let end = i64::try_from(self.clock.now_millis())
            .map_err(|_| AdminError::invalid_argument("clock", "invalid inspection time"))?;
        let cluster = match read(&mut cancel, client.cluster(ns)).await {
            Ok(info) if pins.matches_discovery(&info) => info,
            result => {
                report.fail("nameserver", "identity", result.err().unwrap_or(Failure::Mismatch));
                return Ok(report);
            }
        };
        let route = match read(&mut cancel, client.route(ns, request.topic()))
            .await
            .and_then(|route| routing::verify(pins, &cluster, route))
        {
            Ok(route) => route,
            Err(kind) => {
                report.missing = kind == Failure::MissingRoute;
                report.fail("nameserver", "route", kind);
                return Ok(report);
            }
        };
        let key = match &request.lookup {
            Lookup::Key(id) | Lookup::UniqueId(id) | Lookup::PhysicalId(id) => id,
        };
        let query = MessageIndexQuery {
            topic: request.topic().into(),
            key: key.as_str().into(),
            max_messages: MAX_MESSAGE_KEY_MATCHES as i32,
            begin_timestamp: (end - request.window_ms).max(0),
            end_timestamp: end,
        };
        let mut matches = Vec::new();
        let mut absent = 0;
        report.expected = Some(if request.physical.is_some() { 1 } else { route.len() });
        for (broker, queues) in route {
            let endpoint = &pins.pins()[&broker];
            if request
                .physical
                .as_ref()
                .is_some_and(|(address, _)| address != endpoint)
            {
                continue;
            }
            let found = read(&mut cancel, lookup(client, endpoint, request, &query)).await;
            match found {
                Ok(Some((page, limited))) => {
                    report.truncated |= limited;
                    if let Err(kind) = merge(&mut matches, page, &broker, endpoint, queues.read, &query, request) {
                        report.fail(&broker, "lookup", kind);
                        continue;
                    }
                    report.truncated |= matches.len() >= MAX_MESSAGE_KEY_MATCHES;
                    matches.truncate(MAX_MESSAGE_KEY_MATCHES);
                    report.observed += 1;
                }
                Ok(None) => {
                    report.observed += 1;
                    absent += 1;
                }
                Err(kind) => {
                    report.fail(&broker, "lookup", kind);
                    if terminal(kind) {
                        break;
                    }
                }
            }
        }
        if report.observed == 0 && report.failure_count == 0 {
            report.fail("nameserver", "route", Failure::Mismatch);
        }
        report.missing = Some(absent) == report.expected;
        report.candidates = matches
            .iter()
            .map(|m| Candidate {
                broker: m.broker_name.clone(),
                queue: m.metadata.queue_id,
                offset: m.metadata.queue_offset as u64,
                stored_at_ms: m.metadata.store_timestamp,
            })
            .collect();
        if report.failures.iter().any(|f| terminal(f.kind)) || matches.is_empty() {
            return Ok(report);
        }
        let choice = if matches.len() == 1 {
            if report.truncated || report.failure_count > 0 {
                Choice::ListOnly
            } else {
                Choice::Select(1)
            }
        } else {
            tokio::select! {
                biased;
                _ = &mut cancel => Choice::Cancelled,
                pick = async { choose(report.candidates.clone()).await } => pick,
            }
        };
        report.choice = Some(choice);
        if let Choice::Select(n) = choice {
            if !(1..=matches.len()).contains(&n) {
                report.choice = Some(Choice::Invalid);
                return Ok(report);
            }
            let selected = &matches[n - 1];
            let ambiguous = report.truncated
                || report.failure_count != 0
                || matches
                    .iter()
                    .enumerate()
                    .any(|(i, m)| i != n - 1 && m.metadata.unique_message_id == selected.metadata.unique_message_id);
            let evidence = evidence::Evidence {
                client,
                pins,
                cluster: &cluster,
                selected,
                group: request.group(),
                end,
            };
            evidence.collect(&mut report, ambiguous, &mut cancel).await;
        }
        Ok(report)
    }
}

async fn read<T>(cancel: &mut (impl Future<Output = ()> + Unpin), operation: impl Future<Output = Read<T>>) -> Read<T> {
    let deadline = Instant::now() + Duration::from_secs(2);
    tokio::select! {
        biased;
        _ = cancel => Err(Failure::Cancelled),
        result = tokio::time::timeout_at(deadline, operation) => match result {
            Ok(value) if Instant::now() < deadline => value,
            _ => Err(Failure::Timeout),
        }
    }
}

async fn lookup(
    client: &DefaultMQAdminExt,
    endpoint: &str,
    request: &InspectionRequest,
    query: &MessageIndexQuery,
) -> Read<Option<(Vec<MessageMetadataRead>, bool)>> {
    match &request.lookup {
        Lookup::Key(_) => client.inspect_business_key_at(endpoint, query).await,
        Lookup::UniqueId(_) => client.inspect_producer_id_at(endpoint, query).await,
        Lookup::PhysicalId(_) => {
            let (_, offset) = request.physical.as_ref().ok_or(Failure::Mismatch)?;
            client
                .inspect_physical_at(endpoint, request.topic(), *offset)
                .await
                .map(|row| Some((vec![row], false)))
        }
    }
    .map_err(classify)
}

// Reject a malformed page as a unit. Never let a duplicate queue position
// with conflicting identities become an apparently unique match.
fn merge(
    matches: &mut Vec<MessageKeyMatch>,
    page: Vec<MessageMetadataRead>,
    broker: &str,
    endpoint: &str,
    queues: u32,
    query: &MessageIndexQuery,
    request: &InspectionRequest,
) -> Read<()> {
    // The verified address is the source of truth. Never resolve a host
    // again or follow the address supplied in a returned physical ID.
    let source = endpoint.parse::<std::net::SocketAddr>().ok();
    let original = matches.len();
    for record in page {
        let m = metadata(record);
        if !decode_message_id(&m.message_id).is_ok_and(|id| id.offset >= 0 && Some(id.address) == source) {
            matches.truncate(original);
            return Err(Failure::Mismatch);
        }
        if m.topic != request.topic()
            || m.queue_id < 0
            || m.queue_id as u32 >= queues
            || m.queue_offset < 0
            || !(query.begin_timestamp..=query.end_timestamp).contains(&m.store_timestamp)
            || matches!(&request.lookup, Lookup::PhysicalId(id) if !id.eq_ignore_ascii_case(&m.message_id))
        {
            matches.truncate(original);
            return Err(Failure::Malformed);
        }
        if let Some(other) = matches[original..].iter().find(|other| {
            other.metadata.message_id == m.message_id
                || (other.metadata.queue_id == m.queue_id && other.metadata.queue_offset == m.queue_offset)
        }) {
            if other.metadata == m {
                continue;
            }
            matches.truncate(original);
            return Err(Failure::Malformed);
        }
        matches.push(MessageKeyMatch {
            broker_name: broker.to_owned(),
            metadata: m,
        });
    }
    matches.sort_by(|a, b| {
        b.metadata
            .store_timestamp
            .cmp(&a.metadata.store_timestamp)
            .then_with(|| a.broker_name.cmp(&b.broker_name))
            .then_with(|| a.metadata.queue_id.cmp(&b.metadata.queue_id))
            .then_with(|| a.metadata.queue_offset.cmp(&b.metadata.queue_offset))
    });
    Ok(())
}
