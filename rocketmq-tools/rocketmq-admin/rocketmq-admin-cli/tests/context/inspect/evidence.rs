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

//! Contradictory store and trace evidence, over the real remoting codec.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Probe {
    WrongKeyOrigin,
    WrongUniqueOrigin,
    SamePhysical,
    KeyHits(usize, usize),
    TraceHits(usize),
    KeyCollision(usize),
    UniqueCollision,
    TagCollision,
    CollisionOnly,
    TraceCollision,
    Neutral,
    MatchingPub,
    LegacyPub(&'static str),
    EmptyClientPub,
    WrongPubTopic,
    WrongPubOffset,
    LateConflict,
    MalformedTrace,
}

impl Probe {
    pub(super) fn selector(self) -> [&'static str; 2] {
        match self {
            Self::WrongUniqueOrigin | Self::UniqueCollision => ["--unique-id", ID],
            Self::KeyCollision(_) => ["--key", "slotAa"],
            Self::CollisionOnly => ["--key", "noneAa"],
            Self::TagCollision => ["--key", "T#tagAa"],
            Self::Neutral => ["--key", "neutral"],
            _ => ["--key", KEY],
        }
    }

    pub(super) fn expected(self) -> (Vec<i32>, Vec<i32>, usize) {
        match self {
            Self::WrongKeyOrigin | Self::WrongUniqueOrigin | Self::SamePhysical => (vec![12], vec![12], 2),
            Self::KeyHits(n, m) if m != 0 || n >= 32 => (vec![12], vec![12], 2),
            Self::UniqueCollision | Self::TagCollision | Self::CollisionOnly | Self::KeyCollision(31) => {
                (vec![12], vec![12], 2)
            }
            Self::MalformedTrace => (vec![12, 14, 203, 12], vec![12], 3),
            Self::WrongPubOffset => (vec![33, 14, 203, 12], vec![12], 3),
            _ => (vec![12, 14, 203, 12], vec![12, 12], 3),
        }
    }

    pub(super) fn reply(
        self,
        request: &RemotingCommand,
        first: bool,
        a: SocketAddr,
        b: SocketAddr,
        time: i64,
    ) -> RemotingCommand {
        let endpoint = if first { a } else { b };
        if request.code() != 12 {
            return broker_reply(request, Case::Single, first, endpoint, time);
        }
        let headers = request.ext_fields().unwrap();
        if headers.get("topic").unwrap().as_str() == TRACE {
            assert_eq!(
                headers.get("key").unwrap().as_str(),
                if self == Self::TraceCollision {
                    "TRACECHECKAa"
                } else {
                    ID
                }
            );
            return self.trace(first, endpoint, time);
        }
        assert_eq!(
            headers.get("indexType").unwrap().as_str(),
            if self.selector()[0] == "--unique-id" { "U" } else { "K" }
        );
        assert_eq!(headers.get("key").unwrap().as_str(), self.selector()[1]);
        if self == Self::SamePhysical || first && matches!(self, Self::WrongKeyOrigin | Self::WrongUniqueOrigin) {
            // A claims a frame whose encoded storage address belongs to B.
            return encoded(&[frame(b, 3201, time)]);
        }
        if !first {
            return response(22);
        }
        let mut m = frame(a, 11963, time);
        let keys = match self {
            Self::KeyCollision(n) => Some(format!("slotAa {}", vec!["slotBB"; n].join(" "))),
            Self::Neutral => Some(format!("neutral {}", vec!["DIFF"; 32].join(" "))),
            Self::CollisionOnly => Some(vec!["noneBB"; 32].join(" ")),
            Self::UniqueCollision => Some(vec![format!("U#{ID}"); 31].join(" ")),
            Self::TagCollision => {
                m.properties.set("TAGS", "tagBB").unwrap();
                Some(vec!["T#tagAa"; 31].join(" "))
            }
            Self::TraceCollision => {
                m.properties.set("UNIQ_KEY", "TRACECHECKAa").unwrap();
                None
            }
            _ => None,
        };
        if let Some(keys) = keys {
            m.properties.set("KEYS", &keys).unwrap();
        }
        if let Self::KeyHits(n, extra) = self {
            m.properties.set("KEYS", &vec![KEY; n].join(" ")).unwrap();
            if extra > 0 {
                let mut other = m.clone();
                other.meta.commit_log_offset += 1;
                other.meta.queue_offset += 1;
                other.properties.set("KEYS", &vec![KEY; extra].join(" ")).unwrap();
                return encoded(&[m, other]);
            }
        }
        encoded(&[m])
    }

    fn trace(self, first: bool, endpoint: SocketAddr, time: i64) -> RemotingCommand {
        let mut message = frame(endpoint, 10, time + 10);
        message.topic = TRACE.into();
        message.meta.sys_flag = SysFlag::from_bits(0);
        let producer = if self == Self::TraceCollision {
            "TRACECHECKAa"
        } else {
            ID
        };
        message.properties.set("KEYS", producer).unwrap();
        let sub = format!(
            "SubBefore\x01{}\x01R\x01order-service\x01request\x01{producer}\x010\x02",
            time + 3
        );
        let wire = match self {
            Self::TraceCollision if first => {
                message
                    .properties
                    .set("KEYS", &format!("{producer} {}", vec!["TRACECHECKBB"; 31].join(" ")))
                    .unwrap();
                sub
            }
            Self::TraceCollision | Self::Neutral | Self::KeyCollision(_) | Self::KeyHits(_, _) => return response(22),
            Self::TraceHits(n) if first => {
                message.properties.set("KEYS", &vec![ID; n].join(" ")).unwrap();
                sub
            }
            Self::TraceHits(_) => return response(22),
            Self::MalformedTrace if first => sub.repeat(127) + "InvalidType\x01secret-marker\x02",
            Self::MalformedTrace => sub.repeat(128),
            _ if first == (self == Self::LateConflict) => sub,
            _ => {
                let topic = if matches!(self, Self::WrongPubTopic | Self::LateConflict) {
                    "Other"
                } else {
                    "OrderCreated"
                };
                let offset = if self == Self::WrongPubOffset { 99 } else { 42 };
                let physical = format!("7F000001{:08X}{offset:016X}", endpoint.port());
                let suffix = match self {
                    Self::LegacyPub(value) => value.to_owned(),
                    Self::EmptyClientPub | Self::WrongPubOffset => format!("{physical}\x01false\x01"),
                    _ => format!("{physical}\x01true\x01client"),
                };
                // Empty tags and keys in the middle must preserve the physical ID's position.
                format!(
                    "Pub\x01{time}\x01R\x01pub-group\x01{topic}\x01{ID}\x01\x01\x01host\x011\x010\x010\x01{suffix}\x02"
                )
            }
        };
        message.body = Some(wire.into());
        encoded(&[message])
    }
}

#[tokio::test]
async fn index_origin_must_match_the_responding_master() {
    for probe in [Probe::WrongKeyOrigin, Probe::WrongUniqueOrigin, Probe::SamePhysical] {
        let result = run(Case::Evidence(probe), false, 70).await;
        assert_eq!(result["status"], "partial");
        assert_eq!(result["failures"][0]["target"], "broker-a");
        assert_eq!(result["coverage"]["observedSources"], 1);
        assert!(result["data"]["selected"].is_null());
        let rows = result["data"]["candidates"].as_array().unwrap();
        assert_eq!(rows.len(), usize::from(probe == Probe::SamePhysical));
        assert!(rows.iter().all(|r| r["broker"] == "broker-b"));
    }
}

#[tokio::test]
async fn raw_key_hits_can_exhaust_a_page_before_offset_deduplication() {
    for (n, m) in [(31, 0), (32, 0), (15, 16), (16, 16)] {
        let limited = n + m >= 32;
        let out = run(
            Case::Evidence(Probe::KeyHits(n, m)),
            false,
            if limited { 70 } else { 0 },
        )
        .await;
        assert_eq!(out["data"]["lookupTruncated"], limited);
        assert_eq!(out["data"]["selected"].is_number(), !limited && m == 0);
    }
}

#[tokio::test]
async fn trace_keys_consume_the_same_raw_index_budget() {
    for hits in [31, 32] {
        let out = run(
            Case::Evidence(Probe::TraceHits(hits)),
            false,
            if hits == 32 { 70 } else { 0 },
        )
        .await;
        assert_eq!(out["data"]["traceTruncated"], hits == 32);
        assert_eq!(out["data"]["traceRecords"], 1);
    }
}

#[tokio::test]
async fn conflicting_publications_override_subscription_events_in_either_order() {
    for probe in [
        Probe::MatchingPub,
        Probe::LegacyPub("true"),
        Probe::LegacyPub("true\x01"),
        Probe::LegacyPub("true\x01\x01"),
        Probe::LegacyPub("false\x01"),
        Probe::LegacyPub("false\x01\x01"),
        Probe::EmptyClientPub,
        Probe::WrongPubTopic,
        Probe::WrongPubOffset,
        Probe::LateConflict,
    ] {
        let out = run(Case::Evidence(probe), false, 0).await;
        let consistent = matches!(probe, Probe::MatchingPub | Probe::LegacyPub(_) | Probe::EmptyClientPub);
        assert_eq!(
            out["data"]["trace"],
            if consistent {
                "consumption_observed"
            } else {
                "ambiguous_id"
            },
            "{probe:?}"
        );
        assert_eq!(out["data"]["businessResult"], "unknown");
    }
}

#[tokio::test]
async fn unknown_trace_record_cost_stops_later_brokers() {
    let out = run(Case::Evidence(Probe::MalformedTrace), false, 70).await;
    assert_eq!(out["data"]["trace"], "unknown");
    assert_eq!(out["status"], "partial");
    assert_eq!(out["failures"][0]["stage"], "trace");
}

#[tokio::test]
async fn hash_collisions_charge_the_page_without_becoming_key_matches() {
    for probe in [Probe::KeyCollision(30), Probe::Neutral] {
        let out = run(Case::Evidence(probe), false, 0).await;
        assert_eq!(out["data"]["selected"], 1);
        assert_eq!(out["data"]["lookupTruncated"], false);
    }
    let out = run(Case::Evidence(Probe::KeyCollision(31)), false, 70).await;
    assert_eq!(out["data"]["lookupTruncated"], true);
    assert!(out["data"]["selected"].is_null());
}

#[tokio::test]
async fn hash_collisions_between_normal_unique_and_tag_indexes_consume_slots() {
    for probe in [Probe::UniqueCollision, Probe::TagCollision] {
        let out = run(Case::Evidence(probe), false, 70).await;
        assert_eq!(out["data"]["lookupTruncated"], true);
        assert!(out["data"]["selected"].is_null());
        assert_eq!(out["data"]["candidates"].as_array().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn hash_collisions_with_no_exact_match_still_exhaust_the_page() {
    let out = run(Case::Evidence(Probe::CollisionOnly), false, 70).await;
    assert_eq!(out["data"]["lookupTruncated"], true);
    assert_eq!(out["data"]["candidates"], json!([]));
    assert_eq!(out["status"], "partial");
}

#[tokio::test]
async fn hash_collisions_also_bound_trace_pages() {
    let out = run(Case::Evidence(Probe::TraceCollision), false, 70).await;
    assert_eq!(out["data"]["lookupTruncated"], false);
    assert_eq!(out["data"]["traceTruncated"], true);
    assert_eq!(out["data"]["traceRecords"], 1);
}
