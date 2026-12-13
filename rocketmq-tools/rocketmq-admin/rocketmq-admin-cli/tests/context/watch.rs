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

//! Process-level stream ordering, read budgets and terminal delivery.
use serde_json::{Value, json};
use std::cell::Cell;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::TcpListener;

use super::lag::serve_with_limit;
use super::{Fixture, REFERENCES, example, machine, settings, verify};

const ARGS: &[&str] = &[
    "watch",
    "lag",
    "--context",
    "east-test",
    "--group",
    "order-service",
    "--topic",
    "OrderCreated",
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Six,
    Partial,
    Slow,
    Denied,
    Absent,
    Rewind,
    Closed,
    #[cfg(unix)]
    Interrupt,
}

#[test]
fn watch_options_are_bounded_and_ndjson_is_scoped() {
    let fixture = Fixture::new(&(example() + REFERENCES));
    for args in [
        &["--rounds", "1"][..],
        &["--rounds", "61"],
        &["--interval", "0s"],
        &["--interval", "61s"],
    ] {
        let output = fixture
            .command(ARGS)
            .args(args)
            .arg("--output=ndjson")
            .output()
            .unwrap();
        assert!(verify(output, 64).is_empty());
    }
    for args in [
        &["find", "lag"][..],
        &["doctor", "--context", "east-test"],
        &[
            "diagnose",
            "lag",
            "--context",
            "east-test",
            "--topic",
            "Orders",
            "--group",
            "billing",
        ],
    ] {
        assert!(verify(fixture.command(args).arg("--output=ndjson").output().unwrap(), 64).is_empty());
    }
    for (args, stage) in [
        (&["--rounds", "60", "--interval", "11s"][..], "options"),
        (&["--rounds", "60", "--interval", "10s"], "credentials"),
        (&["--context-file", "secret-marker"], "context"),
    ] {
        let value = machine(
            fixture
                .command(ARGS)
                .args(args)
                .arg("--output=ndjson")
                .output()
                .unwrap(),
            64,
        );
        assert_eq!(value["event"], "summary");
        assert_eq!((value["seq"].as_u64(), value["round"].as_u64()), (Some(1), Some(0)));
        assert_eq!(value["failures"][0]["stage"], stage);
    }
    let help = verify(fixture.command(&["watch", "lag", "--help"]).output().unwrap(), 0);
    assert!(help.contains("ndjson") && help.contains("[default: 6]"));
    for shell in ["bash", "powershell", "zsh", "fish"] {
        let script = verify(fixture.command(&["--generate-completion", shell]).output().unwrap(), 0);
        assert!(
            script.contains("watch") && script.contains("rounds") && script.contains("ndjson"),
            "{shell}"
        );
    }
}

fn readings(broker: &str, index: usize, case: Case) -> Value {
    let a = broker == "broker-a";
    let lag = if a {
        [900, 300, 260, 220, 160, 120][index]
    } else {
        [100, 600, 650, 700, 770, 820][index]
    };
    let mut table = json!({});
    for q in 0..5 {
        let commit = if q != 4 {
            42
        } else if case == Case::Rewind && !a && index == 1 {
            9900
        } else {
            10_000 + 1000 * index
        };
        let key = json!({"brokerName":broker,"topic":"OrderCreated","queueId":q}).to_string();
        table[key] = json!({"brokerOffset":commit+if q==4 {lag}else{0},"consumerOffset":commit,"pullOffset":commit,"lastTimestamp":0});
    }
    json!({"offsetTable":table,"consumeTps":1.0})
}

async fn run(case: Case, format: &str, exit: i32) -> String {
    let rounds = if case == Case::Six { 6 } else { 3 };
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |s: &TcpListener| s.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&(settings(&addr(&ns), &addr(&a), &addr(&b)) + REFERENCES));
    let broker = |name: &str, listener: &TcpListener| {
        json!({"cluster":"EastTestCluster","brokerName":name,
        "brokerAddrs":{"0":addr(listener)},"enableActingMaster":false})
    };
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":5,"writeQueueNums":5,"perm":6,"topicSysFlag":0});
    let mut cmd = tokio::process::Command::from(fixture.command(ARGS));
    cmd.args([
        "--interval",
        "1s",
        "--rounds",
        &rounds.to_string(),
        "--output",
        format,
        "--why",
    ])
    .env("COLUMNS", "46")
    .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
    .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
    .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
    .kill_on_drop(true)
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    let first = Cell::new(false);
    let mut requests = Vec::new();
    let mut calls_a = Vec::new();
    let mut calls_b = Vec::new();
    let ns_reply = |request: &rocketmq_protocol::protocol::RemotingCommand, n: usize| {
        if n == 4 && format == "ndjson" {
            assert!(first.get(), "first round not flushed");
        }
        match request.code() {
            106 => Some((
                0,
                json!({"brokerAddrTable":{"broker-a":broker("broker-a",&a),"broker-b":broker("broker-b",&b)},
                "clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}}),
            )),
            105 => {
                let retry = n % 3 == 2;
                assert_eq!(
                    request.ext_fields().unwrap().get("topic").unwrap().as_str(),
                    if retry { "%RETRY%order-service" } else { "OrderCreated" }
                );
                if !retry && case == Case::Absent {
                    return Some((17, json!({})));
                }
                Some((
                    0,
                    json!({"brokerDatas":[broker("broker-a",&a),broker("broker-b",&b)],
                    "queueDatas":[queue("broker-a"),queue("broker-b")],"filterServerTable":{}}),
                ))
            }
            other => panic!("unexpected NameServer code {other}"),
        }
    };
    let capture = async {
        let mut bytes = Vec::new();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        if format == "ndjson" {
            reader.read_until(b'\n', &mut bytes).await.unwrap();
            first.set(true);
        }
        if case != Case::Closed {
            reader.read_to_end(&mut bytes).await.unwrap();
        }
        drop(reader);
        let mut output = child.wait_with_output().await.unwrap();
        output.stdout = bytes;
        output
    };
    let a_reply = |req: &rocketmq_protocol::protocol::RemotingCommand, n: usize| {
        assert_eq!(req.code(), 208);
        assert_eq!(req.ext_fields().unwrap().get("topic").unwrap().as_str(), "OrderCreated");
        #[cfg(unix)]
        if case == Case::Interrupt {
            rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
            return None;
        }
        Some((0, readings("broker-a", n - 1, case)))
    };
    let b_reply = |req: &rocketmq_protocol::protocol::RemotingCommand, n: usize| {
        assert_eq!(req.code(), 208);
        assert_eq!(
            req.ext_fields().unwrap().get("consumerGroup").unwrap().as_str(),
            "order-service"
        );
        match case {
            Case::Partial if n == 2 => Some((1, json!({}))),
            Case::Slow => None,
            Case::Denied => Some((16, json!({}))),
            _ => Some((0, readings("broker-b", n - 1, case))),
        }
    };
    let output = tokio::time::timeout(Duration::from_secs(18), async {
        tokio::select! {
            output = capture => output,
            _ = serve_with_limit(&ns, &mut requests, 3 * rounds, ns_reply) => unreachable!(),
            _ = serve_with_limit(&a, &mut calls_a, rounds, a_reply) => unreachable!(),
            _ = serve_with_limit(&b, &mut calls_b, rounds, b_reply) => unreachable!(),
        }
    })
    .await
    .unwrap();
    let (lookups, masters) = match case {
        Case::Absent => (1, (0, 0)),
        Case::Denied | Case::Closed | Case::Slow => (1, (1, 1)),
        #[cfg(unix)]
        Case::Interrupt => (1, (1, 0)),
        _ => (rounds, (rounds, rounds)),
    };
    assert_eq!(requests, [106, 105, 105].repeat(lookups), "{case:?} {output:?}");
    assert_eq!((calls_a.len(), calls_b.len()), masters);
    if format != "table" && case != Case::Closed {
        assert!(output.stderr.is_empty(), "{output:?}");
    }
    let text = verify(output, exit);
    assert!(!text.contains("127.0.0.1") && !text.contains('\x1b'));
    text
}

fn records(text: &str) -> Vec<Value> {
    assert!(text.ends_with('\n'));
    text.lines()
        .enumerate()
        .map(|(i, line)| {
            let event: Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["schema"], "rocketmq.admin/v1");
            assert_eq!(event["operation"], "watch.lag");
            assert_eq!(event["seq"], i + 1);
            assert_eq!(event["scope"]["group"], "order-service");
            event
        })
        .collect()
}

#[tokio::test]
async fn watch_six_flushed_rounds_have_exactly_one_tail() {
    let events = records(&run(Case::Six, "ndjson", 0).await);
    assert_eq!(events.len(), 7);
    let summary = &events[6];
    assert_eq!(summary["event"], "summary");
    assert_eq!(summary["exitCode"], 0);
    let data = &summary["data"];
    for (i, total) in ["1000", "900", "910", "920", "930", "940"].iter().enumerate() {
        let event = &events[i];
        assert_eq!(event["event"], "round");
        assert_eq!(event["round"], i + 1);
        assert_eq!(event["data"]["scheduledMs"], i * 1000);
        assert_eq!(event["data"]["attempted"], 5);
        assert_eq!(event["data"]["totalLag"], *total);
        assert_eq!(data["samples"][i]["data"], event["data"]);
        assert!(event.get("exitCode").is_none());
    }
    assert_eq!(data["trend"], "mixed");
    assert_eq!(data["lagDelta"], "-60");
    assert_eq!(data["rows"][0]["lagDelta"], "-780");
    assert_eq!(data["rows"][0]["trend"], "recovering");
    assert_eq!(data["rows"][1]["lagDelta"], "720");
    assert_eq!(data["rows"][1]["grewEveryInterval"], true);
    assert_eq!(
        data["rows"][1]["values"],
        json!(["100", "600", "650", "700", "770", "820"])
    );
}

#[tokio::test]
async fn watch_keeps_gaps_and_recovers_without_bridging_a_failed_read() {
    let events = records(&run(Case::Partial, "ndjson", 70).await);
    assert_eq!(events.len(), 4);
    assert_eq!(events[1]["data"]["observedLag"], "300");
    assert!(events[1]["data"]["totalLag"].is_null());
    assert_eq!(events[2]["data"]["totalLag"], "910");
    assert!(events[2]["data"]["lagDelta"].is_null());
    assert_eq!(events[3]["status"], "partial");
    assert!(events[3]["data"]["trend"].is_null());
}

#[tokio::test]
async fn watch_overrun_marks_occupied_slots_without_catch_up_reads() {
    // The first read at B exhausts the two-second RPC budget. Neither
    // the 1s nor 2s slot may start an additional discovery request.
    let events = records(&run(Case::Slow, "ndjson", 70).await);
    assert_eq!(events.len(), 4);
    assert_eq!(events[0]["data"]["observedLag"], "900");
    for event in &events[1..=2] {
        assert_eq!(event["status"], "missing");
        assert_eq!(event["data"]["gap"], "missed_slot");
        assert!(event["data"]["startedMs"].is_null());
        assert_eq!(event["data"]["attempted"], 0);
    }
    assert_eq!(events[3]["status"], "partial");
    assert_eq!(events[3]["data"]["missingRounds"], 2);
    assert!(events[3]["data"]["lagDelta"].is_null());
}

#[tokio::test]
async fn watch_six_round_narrow_table_includes_coverage_and_persistence() {
    let table = run(Case::Six, "table", 0).await;
    assert!(table.lines().all(|line| line.len() <= 46), "{table}");
    for expected in [
        "grew in every interval",
        "+720",
        "-780",
        "mixed",
        "6/6 complete rounds",
        "2/2 in every recorded round",
    ] {
        assert!(table.contains(expected), "{table}");
    }
}

#[tokio::test]
async fn watch_json_and_narrow_table_suppress_regression_trends() {
    let value: Value = serde_json::from_str(&run(Case::Rewind, "json", 0).await).unwrap();
    assert!(value.get("seq").is_none() && value.get("event").is_none());
    assert_eq!(value["status"], "snapshot_only");
    assert!(value["data"]["lagDelta"].is_null());
    let table = run(Case::Rewind, "table", 0).await;
    assert!(table.lines().all(|line| line.len() <= 46), "{table}");
    assert!(
        table.contains("offset rewind") && table.contains("| breaks the comparison"),
        "{table}"
    );
    assert!(table.contains("Snapshots only") && !table.contains("grew in every interval"));
}

#[tokio::test]
async fn watch_fatal_reads_and_broken_output_stop_new_rounds() {
    for (case, exit) in [(Case::Denied, 77), (Case::Absent, 66), (Case::Closed, 70)] {
        let events = records(&run(case, "ndjson", exit).await);
        if case == Case::Closed {
            assert_eq!(events.len(), 1);
        } else {
            assert_eq!(events.len(), 2);
            assert_eq!(events[1]["exitCode"], exit);
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn watch_interrupt_drains_the_current_read_and_emits_a_cancelled_tail() {
    let events = records(&run(Case::Interrupt, "ndjson", 130).await);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["data"]["attempted"], 4);
    assert_eq!(events[1]["status"], "cancelled");
    assert_eq!(events[1]["exitCode"], 130);
}
