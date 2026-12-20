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

//! Exercise the collector through the production read session. The listeners
//! accept only the expected read RPCs and record their actual fan-out.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_admin_core::core::diagnosis::{EvidenceSource, RuleOutcome};
use rocketmq_admin_core::read_client_adapter::{ReadAdminBuilder, ReadAdminSession};
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::{Diagnosis, collect};
use crate::next::reads::Scope;

const GROUP: &str = "order-service";
const NOW: i64 = 1_800_000_000_000;
const A: &str = "broker-a";
const B: &str = "broker-b";
const RETRY: &str = "%RETRY%order-service";
const DLQ: &str = "%DLQ%order-service";
const ORDERS: &str = "OrderCreated";
const TOPICS: [(&str, i64); 5] = [
    ("Audit", 200),
    (ORDERS, 5_500),
    ("Invoices", 1_000),
    ("Refunds", 100),
    ("Sales", 2_000),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case<'a> {
    Mcp { lag: &'a Value, group: &'a Value },
    Disabled,
    DeniedRoute,
    AllTopics,
    NoTables,
    NoConnections,
    NoProgress,
    NoSetting,
    NoTopicConfigs,
    MissingEnablement,
    StaleTopic,
    GroupOnlyOnA,
}

#[derive(Default)]
struct Calls(RefCell<Vec<(&'static str, RequestCode, String)>>);

impl Calls {
    fn topics(&self, peer: &str, code: RequestCode) -> Vec<String> {
        let mut topics = self
            .0
            .borrow()
            .iter()
            .filter(|(source, operation, _)| *source == peer && *operation == code)
            .map(|(_, _, topic)| topic.clone())
            .collect::<Vec<_>>();
        topics.sort();
        topics
    }

    async fn serve(
        &self,
        listener: &TcpListener,
        peer: &'static str,
        reply: impl Fn(RequestCode, &str) -> RemotingCommand,
    ) {
        // Startup can open a second connection while the first one is idle.
        let reply = &reply;
        let mut sockets = FuturesUnordered::new();
        loop {
            let (mut stream, _) = tokio::select! {
                accepted = listener.accept() => accepted.unwrap(),
                _ = sockets.next(), if !sockets.is_empty() => continue,
            };
            sockets.push(async move {
                let mut input = BytesMut::new();
                while stream.read_buf(&mut input).await.unwrap() != 0 {
                    while let Some(request) =
                        RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap()
                    {
                        let code = RequestCode::from(request.code());
                        let topic = request.ext_field("topic").unwrap_or_default();
                        self.0.borrow_mut().push((peer, code, topic.to_owned()));
                        let response = reply(code, topic).set_opaque(request.opaque());
                        stream
                            .write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
                            .await
                            .unwrap();
                    }
                }
            });
        }
    }
}

fn response(body: Value) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn queue(topic: &str, broker: &str, id: i32) -> String {
    json!({"topic":topic, "brokerName":broker, "queueId":id}).to_string()
}

fn offsets(broker: &str, topic: &str) -> Value {
    let mut table = json!({});
    for (name, backlog) in TOPICS {
        if !topic.is_empty() && name != topic {
            continue;
        }
        let lag = if broker == B { backlog } else { 20 };
        for id in 0..5 {
            table[queue(name, broker, id)] = json!({
                "brokerOffset":lag + 5, "consumerOffset":5, "pullOffset":5,
                "lastTimestamp": NOW - if broker == B { 540_000 } else { 1_000 }
            });
        }
    }
    json!({"consumeTps":2.0,"offsetTable":table})
}

fn mcp_offsets(lag: &Value, broker: &str, topic: &str) -> Value {
    let mut table = json!({});
    for row in lag["worst_queues"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|q| q["broker_name"] == broker)
    {
        assert_eq!(row["topic"], topic);
        assert!(row["last_observed_at"].is_null());
        let id = i32::try_from(row["queue_id"].as_i64().unwrap()).unwrap();
        table[queue(topic, broker, id)] = json!({
            "brokerOffset":row["broker_offset"],"consumerOffset":row["consumer_offset"],
            "pullOffset":row["consumer_offset"],"lastTimestamp":0
        });
    }
    // The snapshot rate is a sum over both masters.
    json!({"consumeTps":lag["consume_tps"].as_f64().unwrap()/2.0,"offsetTable":table})
}

fn denied() -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission.to_i32()).set_remark("denied")
}

fn broker_reply(broker: &str, case: Case<'_>, code: RequestCode, topic: &str) -> RemotingCommand {
    if matches!(
        (case, code),
        (Case::NoTables, RequestCode::GetAllSubscriptionGroupConfig)
            | (Case::NoConnections, RequestCode::GetConsumerConnectionList)
            | (Case::NoProgress, RequestCode::GetConsumeStats)
            | (Case::NoSetting, RequestCode::GetBrokerConfig)
            | (Case::NoTopicConfigs, RequestCode::GetAllTopicConfig)
    ) {
        return denied();
    }
    let (disabled, offline, clients) = match case {
        Case::Mcp { group, .. } => (
            group["consume_disabled_brokers"]
                .as_array()
                .unwrap()
                .contains(&json!(broker)),
            group["offline_brokers"].as_array().unwrap().contains(&json!(broker)),
            2,
        ),
        Case::Disabled | Case::NoConnections | Case::NoProgress | Case::NoSetting => (broker == B, false, 1),
        _ => (false, false, 1),
    };
    if code == RequestCode::GetConsumerConnectionList && (offline || case == Case::GroupOnlyOnA) {
        if case == Case::GroupOnlyOnA && broker == B {
            return denied();
        }
        return RemotingCommand::create_response_command_with_code(ResponseCode::ConsumerNotOnline.to_i32());
    }
    let groups = match (case, broker) {
        (Case::GroupOnlyOnA, B) => json!({}),
        (Case::MissingEnablement, A) => json!({(GROUP):{"groupName":GROUP}}),
        _ => json!({(GROUP):{"groupName":GROUP,"consumeEnable": !disabled}}),
    };
    let version = json!({"counter":1,"timestamp":1,"stateVersion":0});
    response(match code {
        RequestCode::GetAllSubscriptionGroupConfig => json!({
            "subscriptionGroupTable":groups,
            "forbiddenTable":{},"dataVersion":version
        }),
        RequestCode::GetConsumerConnectionList => {
            let connections = (0..clients).map(|id| {
                json!({"clientId":format!("consumer-{id}"),"clientAddr":"loopback","language":"RUST","version":1})
            }).collect::<Vec<_>>();
            json!({"connectionSet":connections,"consumeType":"CONSUME_PASSIVELY","messageModel":"CLUSTERING","subscriptionTable":{}})
        }
        RequestCode::GetAllTopicConfig => {
            let mut table = json!({});
            let (topics, count): (&[_], _) = match case {
                Case::Mcp { lag, .. } => (&[(lag["topic"].as_str().unwrap(), 0)], 4),
                _ => (&TOPICS, 5),
            };
            for &(name, _) in topics {
                table[name] = json!({"topicName":name,"readQueueNums":count,"writeQueueNums":count,"perm": if case == Case::StaleTopic && broker == A { 2 } else { 6 },
                    "topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{}});
            }
            json!({"topicConfigTable":table,"dataVersion":version})
        }
        RequestCode::GetConsumeStats => match case {
            Case::Mcp { lag, .. } => mcp_offsets(lag, broker, topic),
            _ => offsets(broker, topic),
        },
        RequestCode::GetTopicStatsInfo if matches!(case, Case::Mcp { .. }) => {
            json!({"topicPutTps":0.0,"offsetTable":{}})
        }
        RequestCode::GetTopicStatsInfo => {
            assert!(matches!(topic, RETRY | DLQ));
            if case == Case::Disabled && broker == A && topic == RETRY {
                return denied();
            }
            json!({"topicPutTps":0.0,"offsetTable":{(queue(topic,broker,0)):{
                "minOffset":0,"maxOffset":0,"lastUpdateTimestamp":0
            }}})
        }
        RequestCode::GetBrokerConfig => {
            assert!(disabled);
            let protection = !matches!(case, Case::Mcp { .. });
            return RemotingCommand::create_response_command_with_code(0)
                .set_body(format!("disableConsumeIfConsumerReadSlowly={protection}\n").into_bytes());
        }
        _ => panic!("unexpected Broker RPC {code:?}"),
    })
}

enum Fixture<'a> {
    Diagnosis(Case<'a>),
    Recording,
}

impl Calls {
    fn recording_reply(&self, broker: &str, code: RequestCode, topic: &str) -> RemotingCommand {
        if code == RequestCode::GetBrokerConsumeStats {
            let stats = offsets(broker, "");
            let total = stats["offsetTable"]
                .as_object()
                .unwrap()
                .values()
                .map(|row| row["brokerOffset"].as_i64().unwrap() - row["consumerOffset"].as_i64().unwrap())
                .sum::<i64>();
            return response(json!({
                "consumeStatsList":[{(GROUP):[stats]}],"totalDiff":total,"totalInflightDiff":0
            }));
        }
        // Only the second unfiltered sample grows. Reusing the later why
        // observation for both reads would silently erase that difference.
        if broker == B
            && code == RequestCode::GetConsumeStats
            && topic.is_empty()
            && self.topics(B, code).iter().filter(|t| t.is_empty()).count() == 2
        {
            let mut stats = offsets(B, "");
            let offset = &mut stats["offsetTable"][queue(ORDERS, B, 0)]["brokerOffset"];
            *offset = json!(offset.as_i64().unwrap() + 1);
            return response(stats);
        }
        broker_reply(broker, Case::Disabled, code, topic)
    }
}

pub(in crate::next) async fn with_group(test: impl AsyncFnOnce(&mut ReadAdminSession, &mut Scope)) {
    exercise(Fixture::Recording, test).await;
}

async fn exercise<T>(
    fixture: Fixture<'_>,
    test: impl AsyncFnOnce(&mut ReadAdminSession, &mut Scope) -> T,
) -> (T, Calls, usize) {
    let names = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pins = [(A, a.local_addr().unwrap()), (B, b.local_addr().unwrap())];
    let (case, budget) = match fixture {
        Fixture::Diagnosis(case) => (case, 100),
        Fixture::Recording => (Case::Disabled, 200),
    };
    let (cluster, count) = match case {
        Case::Mcp { lag, .. } => (lag["cluster"].as_str().unwrap(), 4),
        _ => ("East", 5),
    };
    let mut scope = Scope {
        cluster: cluster.into(),
        masters: pins.map(|(name, addr)| (name.to_owned(), addr.to_string())).into(),
        without_master: Default::default(),
        now_millis: NOW,
        remaining: budget,
        health: crate::next::reads::HealthInventory::Registered,
        source: crate::next::reads::Source::Live,
        truncated: false,
    };
    let address = names.local_addr().unwrap();
    let mut session = ReadAdminBuilder::new(crate::commands::test_client_runtime())
        .namesrv_addr(address.to_string())
        .instance_name(format!("diagnosis-{}", address.port()))
        .vip_channel_enabled(false)
        .timeout_millis(2_000)
        .build_and_start()
        .await
        .unwrap();
    let calls = Calls::default();
    let reply = |broker: &str, code, topic: &str| match fixture {
        Fixture::Diagnosis(case) => broker_reply(broker, case, code, topic),
        Fixture::Recording => calls.recording_reply(broker, code, topic),
    };
    let result = tokio::select! {
        result = Box::pin(test(&mut session, &mut scope)) => result,
        _ = calls.serve(&names, "names", |code, _| {
            if matches!(fixture, Fixture::Recording) && code == RequestCode::GetTopicsByCluster {
                let mut topics = TOPICS.iter().map(|(name, _)| *name).collect::<Vec<_>>();
                topics.extend([RETRY, DLQ]);
                return response(json!({"topicList":topics}));
            }
            assert_eq!(code, RequestCode::GetRouteinfoByTopic);
            if case == Case::DeniedRoute {
                return denied();
            }
            let brokers = pins.map(|(name, addr)| json!({
                "cluster":cluster,"brokerName":name,"enableActingMaster":false,
                "brokerAddrs":{"0":addr.to_string()}
            }));
            let queues = pins.map(|(name, _)| json!({
                "brokerName":name,"readQueueNums":count,"writeQueueNums":count,"perm":6,"topicSysFlag":0
            }));
            let start = usize::from(case == Case::StaleTopic);
            response(json!({"brokerDatas":&brokers[start..],"queueDatas":&queues[start..],"filterServerTable":{}}))
        }) => unreachable!(),
        _ = calls.serve(&a, A, |code, topic| reply(A, code, topic)) => unreachable!(),
        _ = calls.serve(&b, B, |code, topic| reply(B, code, topic)) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("collector stalled"),
    };
    session.shutdown().await;
    (result, calls, scope.remaining)
}

async fn run(case: Case<'_>) -> (Diagnosis, Calls) {
    let topic = match case {
        Case::Mcp { lag, .. } => lag["topic"].as_str(),
        Case::AllTopics | Case::NoProgress => None,
        _ => Some(ORDERS),
    };
    let (collected, calls, remaining) = exercise(Fixture::Diagnosis(case), async |session, scope| {
        collect(session, scope, GROUP, topic).await
    })
    .await;
    assert_eq!(100 - remaining, calls.0.borrow().len());
    for peer in [A, B] {
        for code in [
            RequestCode::GetAllSubscriptionGroupConfig,
            RequestCode::GetAllTopicConfig,
            RequestCode::GetConsumerConnectionList,
        ] {
            let absent = case == Case::GroupOnlyOnA && peer == B && code == RequestCode::GetConsumerConnectionList;
            assert_eq!(
                calls.topics(peer, code).len(),
                usize::from(!absent),
                "{code:?} on {peer}"
            );
        }
        assert_eq!(calls.topics(peer, RequestCode::GetTopicStatsInfo), [DLQ, RETRY]);
    }
    (collected.unwrap(), calls)
}

fn verdict<'a>(report: &'a Diagnosis, id: &str) -> &'a RuleOutcome {
    &report.topics[0].rules.iter().find(|r| r.rule_id == id).unwrap().outcome
}

#[tokio::test]
async fn why_matches_mcp_causes_for_the_same_observations() {
    // The standalone MCP workspace is present in a checkout, outside the published CLI crate.
    let query = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../rocketmq-ai/rocketmq-mcp-query");
    if !tokio::fs::try_exists(query.join("Cargo.toml")).await.unwrap() {
        return;
    }
    for name in [
        "disabled_on_one_broker",
        "missing_on_one_broker",
        "offline",
        "low_throughput",
        "broker_concentration",
    ] {
        let path = query.join("tests/fixtures/consumer_lag").join(format!("{name}.json"));
        let report: Value = serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
        compare_report(name, &report).await;
    }
}

async fn compare_report(name: &str, report: &Value) {
    let items = report["evidence_snapshot"]["items"].as_array().unwrap();
    let observation = |name: &str| &items.iter().find(|item| item["id"] == name).unwrap()["payload"]["data"];
    let group = observation("consumer_group");
    let lag = observation("consumer_lag");
    // Only replay small, complete snapshots whose entire queue set is present.
    assert_eq!(group["consumer_group"], GROUP);
    assert_eq!(group["configured_broker_count"], 2);
    assert_eq!(
        group["online_consumer_count"],
        2 * group["online_broker_count"].as_u64().unwrap()
    );
    assert_eq!(lag["queue_count"], lag["worst_queues"].as_array().unwrap().len());
    assert_eq!(lag["inflight_total"], 0);
    assert_eq!(observation("retry_topic_stats")["exists"], false);
    assert_eq!(observation("dead_letter_topic_stats")["exists"], false);

    let (diagnosis, _) = run(Case::Mcp { lag, group }).await;
    assert!(diagnosis.topics[0].coverage.values().all(|source| source.is_complete()));
    assert!(matches!(verdict(&diagnosis, "consume_delay"), RuleOutcome::Unknown(_)));
    let result = crate::next::verbs::why::report(GROUP, diagnosis, true, false);
    let data = serde_json::to_value(result.diagnosis.unwrap()).unwrap();
    assert_eq!(data["topics"], json!([report["target"]["topic"]]));
    let causes = data["causes"].as_array().unwrap();
    let expected = report["root_causes"].as_array().unwrap();
    assert!(!expected.is_empty());
    assert_eq!(causes.len(), expected.len(), "{name}");
    for (actual, mcp) in causes.iter().zip(expected) {
        assert_eq!(actual["rule"], mcp["rule_id"], "{name}");
        assert_eq!(actual["reason"], mcp["reasoning"], "{name}");
        assert_eq!(actual["evidence"], mcp["evidence_refs"], "{name}");
        assert_eq!(actual["explains"], json!([]), "{name}");
    }
}

#[tokio::test]
async fn a_denied_route_does_not_suppress_pinned_lag_or_group_evidence() {
    let (report, calls) = run(Case::DeniedRoute).await;
    assert_eq!(calls.topics("names", RequestCode::GetRouteinfoByTopic), [ORDERS]);
    for peer in [A, B] {
        assert_eq!(calls.topics(peer, RequestCode::GetConsumeStats), [ORDERS]);
    }
    assert!(matches!(
        verdict(&report, "read_permission_missing"),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::RuledOut(_)
    ));
    assert!(matches!(
        verdict(&report, "lag_concentrated_on_broker"),
        RuleOutcome::Holds(_)
    ));
    assert!(matches!(
        verdict(&report, "retry_queue_growing"),
        RuleOutcome::RuledOut(_)
    ));
}

#[tokio::test]
async fn losing_one_retry_read_preserves_other_evidence_and_the_disabled_broker() {
    let (report, calls) = run(Case::Disabled).await;
    assert_eq!(calls.topics("names", RequestCode::GetRouteinfoByTopic), [ORDERS]);
    for peer in [A, B] {
        assert_eq!(calls.topics(peer, RequestCode::GetConsumeStats), [ORDERS]);
    }
    assert!(calls.topics(A, RequestCode::GetBrokerConfig).is_empty());
    assert_eq!(calls.topics(B, RequestCode::GetBrokerConfig).len(), 1);
    assert_eq!(report.auto_disabled, BTreeSet::from([B.to_owned()]));
    assert_eq!(report.topics.len(), 1);
    let topic = &report.topics[0];
    let rule = |id: &str| verdict(&report, id);
    assert!(matches!(rule("consumption_disabled"), RuleOutcome::Holds(_)));
    assert!(matches!(rule("retry_queue_growing"), RuleOutcome::Unknown(_)));
    assert!(matches!(rule("dead_letter_queue_growing"), RuleOutcome::RuledOut(_)));
    let retry = &topic.coverage[&EvidenceSource::RetryTopicStats];
    assert_eq!((retry.expected, retry.answered), (Some(2), 1));
    assert!(retry.unanswered().contains_key(A));
    for symptom in ["lag_concentrated_on_broker", "consume_delay"] {
        assert!(topic.explains.contains(&("consumption_disabled", symptom)));
    }
}

#[tokio::test]
async fn ranks_five_topics_once_and_only_diagnoses_the_three_largest_backlogs() {
    let (report, calls) = run(Case::AllTopics).await;
    let names = report
        .topics
        .iter()
        .map(|t| t.topic.as_deref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, [ORDERS, "Sales", "Invoices"]);
    assert_eq!(report.skipped, ["Audit", "Refunds"]);
    assert!(report.selection.as_ref().unwrap().is_complete());
    assert_eq!(
        calls.topics("names", RequestCode::GetRouteinfoByTopic),
        ["Invoices", ORDERS, "Sales"]
    );
    for peer in [A, B] {
        assert_eq!(
            calls.topics(peer, RequestCode::GetConsumeStats),
            ["", "Invoices", ORDERS, "Sales"]
        );
        assert!(calls.topics(peer, RequestCode::GetBrokerConfig).is_empty());
    }
    assert!(report.auto_disabled.is_empty());
}

#[tokio::test]
async fn configuration_failures_do_not_skip_connection_or_topic_reads() {
    let (report, _) = run(Case::NoTables).await;
    let observed = &report.topics[0];
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::Unknown(_)
    ));
    assert!(
        observed
            .gaps
            .iter()
            .any(|gap| gap.source == EvidenceSource::ConsumerGroup)
    );
    assert!(observed.coverage[&EvidenceSource::ConsumerConnections].is_complete());
    assert!(matches!(verdict(&report, "consume_delay"), RuleOutcome::Holds(_)));
    assert!(!format!("{report:?}").contains("127.0.0.1"));
}

#[tokio::test]
async fn failed_connections_never_become_a_confirmed_offline_group() {
    let (report, _) = run(Case::NoConnections).await;
    assert!(matches!(
        verdict(&report, "no_online_consumer"),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::Holds(_)
    ));
    assert_eq!(
        report.topics[0].coverage[&EvidenceSource::ConsumerConnections]
            .unanswered()
            .len(),
        2
    );
}

#[tokio::test]
async fn failed_selection_keeps_group_findings_without_fabricating_a_topic() {
    let (report, calls) = run(Case::NoProgress).await;
    assert!(!report.selection.as_ref().unwrap().is_complete());
    assert!(report.topics[0].topic.is_none());
    assert!(calls.topics("names", RequestCode::GetRouteinfoByTopic).is_empty());
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::Holds(_)
    ));
    assert!(matches!(verdict(&report, "consume_delay"), RuleOutcome::Unknown(_)));
}

#[tokio::test]
async fn a_failed_optional_setting_does_not_claim_an_automatic_change() {
    let (report, _) = run(Case::NoSetting).await;
    assert!(report.auto_disabled.is_empty());
    assert_eq!(report.protection_unknown, BTreeSet::from([B.to_owned()]));
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::Holds(_)
    ));
    assert!(
        report.topics[0]
            .gaps
            .iter()
            .any(|gap| gap.source == EvidenceSource::BrokerSummary)
    );
}

#[tokio::test]
async fn topic_configuration_is_optional_attribution_for_the_effective_route() {
    let (report, _) = run(Case::NoTopicConfigs).await;
    assert!(
        report.topics[0]
            .gaps
            .iter()
            .any(|gap| gap.source == EvidenceSource::TopicConfig)
    );
    assert!(matches!(
        verdict(&report, "read_permission_missing"),
        RuleOutcome::RuledOut(_)
    ));
}

#[tokio::test]
async fn missing_enablement_is_unknown_even_when_the_wire_default_is_true() {
    let (report, _) = run(Case::MissingEnablement).await;
    assert!(matches!(
        verdict(&report, "consumption_disabled"),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(
        verdict(&report, "no_online_consumer"),
        RuleOutcome::RuledOut(_)
    ));
}

#[tokio::test]
async fn a_stale_topic_outside_the_route_cannot_deny_reads() {
    let (report, _) = run(Case::StaleTopic).await;
    assert!(matches!(
        verdict(&report, "read_permission_missing"),
        RuleOutcome::RuledOut(_)
    ));
}

#[tokio::test]
async fn confirmed_absence_excludes_a_master_from_connection_coverage() {
    let (report, _) = run(Case::GroupOnlyOnA).await;
    let coverage = &report.topics[0].coverage[&EvidenceSource::ConsumerConnections];
    assert_eq!((coverage.expected, coverage.answered), (Some(1), 1));
    assert!(matches!(verdict(&report, "no_online_consumer"), RuleOutcome::Holds(_)));
}
