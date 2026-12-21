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

//! Run the read-only executable against the two Brokers from the lag incident.

#[path = "why/incident.rs"]
mod incident;

use std::net::SocketAddr;
use std::process::Output;
use std::time::Duration;

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpSocket};
use tokio::process::Command;

use super::{Fixture, REFERENCES, lag::serve_frames, machine, settings, verify};

const GROUP: &str = "order-service";
const TOPIC: &str = "OrderCreated";
const A: &str = "broker-a";
const B: &str = "broker-b";

#[derive(Clone, Copy)]
enum BrokerA {
    Running,
    Stopped,
}

#[tokio::test]
async fn disabled_consumption_explains_both_the_concentration_and_the_delay() {
    let text = verify(BrokerA::Running.invoke(&[]).await, 0);
    assert_order(
        &text,
        &["CAUSE", "consumption_disabled", "explains", "RULED OUT", "Next"],
    );
    assert!(text.contains("broker-b") && text.contains("updateSubGroup"));
    assert!(text.contains("99.6%") && text.contains("threshold >= 70.0%"), "{text}");
    assert_eq!(text.matches("Next").count(), 1);

    let report = BrokerA::Running.report(&[], 0).await;
    assert_eq!(report["status"], "complete");
    assert_eq!(report["unknown"], json!([]));
    let data = &report["data"];
    assert_eq!(data["topics"], json!([TOPIC]));
    assert_eq!(data["skipped"], json!([]));
    assert_eq!(data["possibleAutoDisable"], json!([B]));
    assert_eq!(data["causes"].as_array().unwrap().len(), 1);
    let cause = &data["causes"][0];
    assert_eq!(cause["topic"], TOPIC);
    assert_eq!(cause["rule"], "consumption_disabled");
    assert!(cause["reason"].as_str().unwrap().contains(B));
    let symptoms = cause["explains"].as_array().unwrap();
    assert_eq!(symptoms.len(), 2);
    let concentration = symptoms
        .iter()
        .find(|item| item["rule"] == "lag_concentrated_on_broker")
        .unwrap();
    let reason = concentration["reason"].as_str().unwrap();
    assert!(reason.contains("27500") && reason.contains("27600"), "{reason}");
    assert!(symptoms.iter().any(|item| item["rule"] == "consume_delay"));
    assert_eq!(data["ruledOut"].as_array().unwrap().len(), 2);
    assert_eq!(data["ruledOutTotal"], 8);
    assert_next(&report, "group/order-service/config");
    assert!(report["next"][0]["why"].as_str().unwrap().contains("updateSubGroup"));

    let all = BrokerA::Running
        .report(&["--topic", TOPIC, "--all", "--fail-on", "cause"], 1)
        .await;
    assert_eq!(all["status"], "complete");
    let excluded = all["data"]["ruledOut"].as_array().unwrap();
    assert_eq!(excluded.len(), 8);
    assert!(excluded.iter().any(|item| item["rule"] == "retry_queue_growing"));
    for item in excluded {
        assert!(!item["actual"].is_null() && !item["threshold"].is_null());
    }
}

#[tokio::test]
async fn a_stopped_broker_makes_retry_growth_unknown_without_losing_the_cause() {
    let text = verify(BrokerA::Stopped.invoke(&[]).await, 70);
    assert_order(
        &text,
        &[
            "CAUSE",
            "consumption_disabled",
            "RULED OUT",
            "UNKNOWN",
            "retry_queue_growing",
            "Next",
        ],
    );
    for (options, exit) in [
        (&["--all"][..], 70),
        (&["--all", "--allow-unknown"], 0),
        (&["--all", "--allow-unknown", "--fail-on", "cause"], 1),
    ] {
        let report = BrokerA::Stopped.report(options, exit).await;
        assert_eq!(report["status"], "partial");
        assert_eq!(report["data"]["causes"][0]["rule"], "consumption_disabled");
        let excluded = report["data"]["ruledOut"].as_array().unwrap();
        assert!(!excluded.iter().any(|item| item["rule"] == "retry_queue_growing"));
        let retry = report["unknown"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["subject"] == "retry_queue_growing")
            .unwrap();
        assert!(retry["reason"].as_str().unwrap().contains(A));
        assert_next(&report, "broker/broker-a");
    }
}

fn assert_order(text: &str, labels: &[&str]) {
    let mut rest = text;
    for &label in labels {
        rest = rest
            .split_once(label)
            .unwrap_or_else(|| panic!("missing {label} in {rest}"))
            .1;
    }
}

fn assert_next(report: &Value, address: &str) {
    assert_eq!(report["next"].as_array().unwrap().len(), 1);
    let next = &report["next"][0];
    assert_eq!(next["effect"], "read");
    assert_eq!(
        next["argv"],
        json!(["rocketmq-rs", "get", address, "--context", "east-test"])
    );
}

impl BrokerA {
    async fn report(self, options: &[&str], exit: i32) -> Value {
        let mut args = options.to_vec();
        args.push("--output=json");
        let report = machine(self.invoke(&args).await, exit);
        assert_eq!(report["operation"], "why");
        assert_eq!(report["scope"]["context"], "east-test");
        report
    }

    async fn invoke(self, args: &[&str]) -> Output {
        let names = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let pins = [(A, socket.local_addr().unwrap()), (B, b.local_addr().unwrap())];
        // Keep the port bound but do not listen while the Broker is stopped.
        let a = match self {
            Self::Running => Some(socket.listen(32).unwrap()),
            Self::Stopped => None,
        };
        let config = settings(
            &names.local_addr().unwrap().to_string(),
            &pins[0].1.to_string(),
            &pins[1].1.to_string(),
        );
        let fixture = Fixture::new(&(config + REFERENCES));
        let mut command = command(&fixture, &["why", "east-test:group/order-service"]);
        command.args(args);
        let (mut ns, mut left, mut right) = (Vec::new(), Vec::new(), Vec::new());
        tokio::select! {
            child = command.output() => child.unwrap(),
            _ = serve_frames(&names, &mut ns, 1, |request, _| {
                assert_eq!(RequestCode::from(request.code()), RequestCode::GetRouteinfoByTopic);
                assert_eq!(request.ext_field("topic"), Some(TOPIC));
                Some(route(pins))
            }) => unreachable!(),
            _ = async {
                if let Some(a) = &a {
                    serve_frames(a, &mut left, 7, |request, _| Some(broker(A, request, true, 0))).await;
                }
            }, if a.is_some() => unreachable!(),
            _ = serve_frames(&b, &mut right, 8, |request, _| Some(broker(B, request, false, 0))) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("diagnosis stalled {args:?}"),
        }
    }
}

fn command(fixture: &Fixture, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    command
        .kill_on_drop(true)
        .current_dir(&fixture.home)
        .args(args)
        .env("HOME", &fixture.home)
        .env("USERPROFILE", &fixture.home)
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE")
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker");
    command
}

fn route(pins: [(&str, SocketAddr); 2]) -> RemotingCommand {
    let brokers = pins.map(|(name, addr)| {
        json!({
            "cluster":"EastTestCluster", "brokerName":name, "enableActingMaster":false,
            "brokerAddrs":{"0":addr.to_string()}
        })
    });
    let queues = pins.map(|(name, _)| {
        json!({
            "brokerName":name,"readQueueNums":5,"writeQueueNums":5,"perm":6,"topicSysFlag":0
        })
    });
    reply(json!({"brokerDatas":brokers,"queueDatas":queues,"filterServerTable":{}}))
}

fn reply(body: Value) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn broker(name: &str, request: &RemotingCommand, enabled: bool, growth: i64) -> RemotingCommand {
    let version = json!({"counter":1,"timestamp":1,"stateVersion":0});
    let topic = request.ext_field("topic").unwrap_or_default();
    let queue = |topic: &str, id: usize| json!({"topic":topic, "brokerName":name, "queueId":id}).to_string();
    reply(match RequestCode::from(request.code()) {
        RequestCode::GetAllSubscriptionGroupConfig => json!({
            "subscriptionGroupTable":{(GROUP):{"groupName":GROUP,"consumeEnable":enabled,
                "subscriptionDataSet":[{"topic":TOPIC,"expressionType":"TAG","expression":"*","version":0}]}},
            "forbiddenTable":{},"dataVersion":version
        }),
        RequestCode::GetConsumerConnectionList => json!({
            "connectionSet":[{"clientId":"consumer","clientAddr":"loopback","language":"RUST","version":1}],
            "consumeType":"CONSUME_PASSIVELY","subscriptionTable":{}
        }),
        RequestCode::GetAllTopicConfig => json!({
            "topicConfigTable":{(TOPIC):{"topicName":TOPIC,"readQueueNums":5,"writeQueueNums":5,"perm":6,
                "topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{}}},
            "dataVersion":version
        }),
        RequestCode::GetConsumeStats | RequestCode::GetBrokerConsumeStats => {
            let batch = RequestCode::from(request.code()) == RequestCode::GetBrokerConsumeStats;
            if !batch {
                assert_eq!(request.ext_field("consumerGroup"), Some(GROUP));
            }
            assert!(matches!(topic, "" | TOPIC));
            let lags = if name == B {
                [5512, 5488, 5503, 5490, 5507]
            } else {
                [20; 5]
            };
            // Keep the delayed queues inside the nine-minute display bucket.
            let last = chrono::Utc::now().timestamp_millis() - if name == B { 550_000 } else { 45_000 };
            let mut table = json!({});
            for (id, lag) in lags.into_iter().enumerate() {
                table[queue(TOPIC, id)] = json!({
                    "brokerOffset":lag + 5 + growth, "consumerOffset":5, "pullOffset":5, "lastTimestamp":last
                });
            }
            let stats = json!({"consumeTps":2.0,"offsetTable":table});
            if batch {
                json!({"consumeStatsList":[{(GROUP):[stats]}],"totalDiff":lags.iter().sum::<i64>(),"totalInflightDiff":0})
            } else {
                stats
            }
        }
        RequestCode::GetTopicStatsInfo => {
            assert!(matches!(topic, "%RETRY%order-service" | "%DLQ%order-service"));
            json!({"topicPutTps":0.0,"offsetTable":{(queue(topic, 0)):{
                "minOffset":0,"maxOffset":0,"lastUpdateTimestamp":0
            }}})
        }
        RequestCode::GetBrokerConfig if name == B => {
            return RemotingCommand::create_response_command_with_code(0)
                .set_body(b"disableConsumeIfConsumerReadSlowly=true\n".to_vec());
        }
        code => panic!("unexpected Broker RPC {code:?}"),
    })
}
