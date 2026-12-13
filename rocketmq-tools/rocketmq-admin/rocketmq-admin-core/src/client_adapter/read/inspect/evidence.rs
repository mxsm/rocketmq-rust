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

//! Follow-up reads are confined to one selected message.

use rocketmq_client_rust::{ConsumerConnectionRead, MQAdminConsumerObservationReadExt, MQClientException};
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::trace::{TraceRecord, TraceType};

use super::*;
use crate::core::message_index::{DEFAULT_MESSAGE_TRACE_TOPIC, MAX_MESSAGE_KEY_BYTES, MAX_MESSAGE_TRACE_RECORDS};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Commit {
    Recorded(u64),
    Uncommitted,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subscription {
    Listed,
    NotListed,
    Offline,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trace {
    NoProducerId,
    AmbiguousId,
    NoTopic,
    NoGroup,
    NoMatch,
    ConsumptionObserved,
    Unknown,
}

pub(super) struct Evidence<'a> {
    pub client: &'a DefaultMQAdminExt,
    pub pins: &'a DoctorRequest,
    pub cluster: &'a ClusterInfo,
    pub selected: &'a MessageKeyMatch,
    pub group: Option<&'a str>,
    pub end: i64,
}

impl Evidence<'_> {
    pub(super) async fn collect(
        &self,
        report: &mut Inspection,
        ambiguous: bool,
        cancel: &mut (impl Future<Output = ()> + Unpin),
    ) {
        report.trace = Some(Trace::Unknown);
        if let Some(group) = self.group {
            report.commit = Some(Commit::Unknown);
            report.subscription = Some(Subscription::Unknown);
            let broker = &self.selected.broker_name;
            let endpoint = &self.pins.pins()[broker];
            let m = &self.selected.metadata;
            let queue = MessageQueue::from_parts(m.topic.as_str(), broker.as_str(), m.queue_id);
            match read(cancel, self.client.commit(endpoint, group, &queue)).await {
                Ok(value) if value >= 0 => report.commit = Some(Commit::Recorded(value as u64)),
                Ok(_) => report.fail(broker, "commit", Failure::InvalidOffset),
                Err(Failure::Uncommitted) => report.commit = Some(Commit::Uncommitted),
                Err(kind) => {
                    report.fail(broker, "commit", kind);
                    if terminal(kind) {
                        return;
                    }
                }
            }
            let subscription = read(cancel, async {
                match self
                    .client
                    .consumer_connection_at(endpoint.as_str().into(), group.into())
                    .await
                {
                    Ok(ConsumerConnectionRead::Offline) => Ok(Subscription::Offline),
                    Ok(ConsumerConnectionRead::Online(c)) => {
                        let listed = c.get_subscription_table().values().any(|s| s.topic.as_str() == m.topic);
                        Ok(if listed {
                            Subscription::Listed
                        } else {
                            Subscription::NotListed
                        })
                    }
                    Err(e)
                        if e.broker_response_code().or_else(|| {
                            e.source_ref::<MQClientException>()
                                .map(MQClientException::response_code)
                        }) == Some(ResponseCode::ConsumerNotOnline.to_i32()) =>
                    {
                        Ok(Subscription::Offline)
                    }
                    Err(e) => Err(classify(e)),
                }
            })
            .await;
            match subscription {
                Ok(value) => report.subscription = Some(value),
                Err(kind) => {
                    report.fail(broker, "subscription", kind);
                    if terminal(kind) {
                        return;
                    }
                }
            }
        }
        report.trace = Some(self.trace(report, ambiguous, cancel).await);
    }

    async fn trace(
        &self,
        report: &mut Inspection,
        ambiguous: bool,
        cancel: &mut (impl Future<Output = ()> + Unpin),
    ) -> Trace {
        let m = &self.selected.metadata;
        let Some(id) = m.unique_message_id.as_deref().filter(|id| {
            !id.is_empty()
                && id.len() <= MAX_MESSAGE_KEY_BYTES
                && !id.chars().any(|c| c.is_control() || c.is_whitespace())
        }) else {
            return Trace::NoProducerId;
        };
        if ambiguous {
            return Trace::AmbiguousId;
        }
        let route = match read(
            cancel,
            self.client.route(self.pins.nameserver(), DEFAULT_MESSAGE_TRACE_TOPIC),
        )
        .await
        .and_then(|route| routing::verify(self.pins, self.cluster, route))
        {
            Ok(route) => route,
            Err(Failure::MissingRoute) => return Trace::NoTopic,
            Err(kind) => {
                report.fail("nameserver", "trace_route", kind);
                return Trace::Unknown;
            }
        };
        let query = MessageIndexQuery {
            topic: DEFAULT_MESSAGE_TRACE_TOPIC.into(),
            key: id.into(),
            max_messages: MAX_MESSAGE_KEY_MATCHES as i32,
            begin_timestamp: m.store_timestamp,
            end_timestamp: self.end,
        };
        let mut found = false;
        let mut conflict = false;
        for broker in route.keys() {
            let remaining = MAX_MESSAGE_TRACE_RECORDS - report.trace_records;
            if remaining == 0 {
                break;
            }
            let endpoint = &self.pins.pins()[broker];
            match read(cancel, async {
                self.client
                    .inspect_trace_at(endpoint, &query, remaining)
                    .await
                    .map_err(classify)
            })
            .await
            {
                Ok(page) => {
                    report.trace_records += page.records.len();
                    report.trace_truncated |= page.limit_reached;
                    conflict |= page
                        .records
                        .iter()
                        .any(|r| conflicting_publication(r, id, &m.topic, &m.message_id));
                    found |= self.group.is_some_and(|group| {
                        page.records
                            .iter()
                            .any(|r| consumption(r, id, group, m.store_timestamp, self.end))
                    });
                }
                Err(kind) => {
                    // A failed decoder can have consumed any part of this
                    // page's allowance. Never spend that allowance again.
                    report.fail(broker, "trace", kind);
                    return Trace::Unknown;
                }
            }
        }
        if conflict {
            Trace::AmbiguousId
        } else if found {
            Trace::ConsumptionObserved
        } else if report.trace_truncated {
            Trace::Unknown
        } else if self.group.is_none() {
            Trace::NoGroup
        } else {
            Trace::NoMatch
        }
    }
}

// An earlier or later Pub on any trace broker can disambiguate the
// otherwise topic-less Sub events. In the legacy 12-field layout the
// last field is a success flag, not a physical ID.
fn conflicting_publication(record: &TraceRecord, id: &str, topic: &str, physical: &str) -> bool {
    let field = |index: usize| record.fields.get(index).map(|s| s.as_str());
    if record.trace_type != TraceType::Pub || field(4) != Some(id) {
        return false;
    }
    // Java drops trailing empty fields before choosing the layout.
    // TraceRecord already excludes "Pub". Keep empty fields inside the record.
    let mut fields = record.fields.as_slice();
    while fields.len() > 12 && fields.last().is_some_and(|value| value.is_empty()) {
        fields = &fields[..fields.len() - 1];
    }
    field(3).is_some_and(|value| !value.is_empty() && value != topic)
        || (fields.len() >= 13
            && field(11).is_some_and(|value| !value.is_empty() && !value.eq_ignore_ascii_case(physical)))
}

// Sub records have no topic. CLOUD SubAfter can also omit the timestamp
// and group. A publication or an unscoped event is not consumption proof.
fn consumption(record: &TraceRecord, id: &str, group: &str, begin: i64, end: i64) -> bool {
    let (key, time, owner) = match record.trace_type {
        TraceType::SubBefore => (4, 0, 2),
        TraceType::SubAfter => (1, 6, 7),
        TraceType::Pub | TraceType::EndTransaction | TraceType::Recall => return false,
    };
    let field = |index: usize| record.fields.get(index).map(|s| s.as_str());
    field(key) == Some(id)
        && field(owner) == Some(group)
        && field(time)
            .and_then(|s| s.parse::<i64>().ok())
            .is_some_and(|t| (begin..=end).contains(&t))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_publish_missing_fields_other_group_or_unrelated_id_is_consumption() {
        let matches = |step, fields: &[&str]| {
            let record = TraceRecord::new(step, fields.iter().map(|s| (*s).into()).collect());
            consumption(&record, "id", "group", 100, 200)
        };
        let before = ["100", "r", "group", "req", "id", "0"];
        assert!(matches(TraceType::SubBefore, &before));
        assert!(!matches(TraceType::Pub, &before));
        let mut after = ["req", "id", "1", "true", "key", "0", "200", "group"];
        assert!(matches(TraceType::SubAfter, &after));
        assert!(!matches(TraceType::SubAfter, &after[..5]));
        for (index, value) in [(1, "different"), (6, "99"), (6, "201"), (6, "unknown"), (7, "other")] {
            let prev = after[index];
            after[index] = value;
            assert!(!matches(TraceType::SubAfter, &after));
            after[index] = prev;
        }
    }
}
