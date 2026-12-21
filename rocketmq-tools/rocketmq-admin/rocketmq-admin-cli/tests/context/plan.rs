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

//! Real signed process calls. The mock accepts only exact reads.
use std::fs;
use std::process::Stdio;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::{Fixture, REFERENCES, example, lag::serve_frames, machine, settings, verify};

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[path = "plan/apply.rs"]
mod apply;

const ARGS: &[&str] = &[
    "plan",
    "offset",
    "--context",
    "east-test",
    "--topic",
    "InvoiceIssued",
    "--group",
    "invoice-worker",
    "--rewind-to",
];
const TIME: &str = "2026-12-12T10:00:00+08:00";
const FILE: &str = "review secret-marker 审阅.json";

#[test]
fn input_and_destination_are_checked_before_credentials_or_network() {
    let fixture = Fixture::new(&(example() + REFERENCES));
    let run = |args: &[&str]| {
        fixture
            .command(ARGS)
            .current_dir(&fixture.home)
            .args(args)
            .arg("--output=json")
            .output()
            .unwrap()
    };
    for (args, stage) in [
        (vec!["bad-secret-marker"], "rewind_time"),
        (vec!["2026-12-12T10:00:00"], "rewind_time"),
        (
            vec![TIME, "--expected-cluster", "wrong-secret-marker"],
            "expected_cluster",
        ),
    ] {
        let report = machine(run(&args), 64);
        assert_eq!(report["failures"][0]["stage"], stage);
    }
    for (index, value) in [
        (5, "%RETRY%worker"),
        (5, "%DLQ%worker"),
        (5, "RMQ_SYS_TRACE_TOPIC"),
        (5, "Invoice.Issued"),
        (7, "%SYS%worker"),
        (7, "CID_DefaultHeartBeatSyncerTopic"),
        (7, "invoice.worker"),
    ] {
        let mut args = ARGS.to_vec();
        args[index] = value;
        let output = fixture.command(&args).args([TIME, "--output=json"]).output().unwrap();
        let report = machine(output, 64);
        assert_eq!(report["failures"][0]["stage"], "options", "{value}");
        assert!(!report.to_string().contains(value));
    }
    let dest = fixture.home.join(FILE);
    fs::write(&dest, "unchanged").unwrap();
    let report = machine(run(&[TIME, "--save", FILE]), 70);
    assert_eq!(report["failures"][0]["stage"], "review_save");
    assert_eq!(fs::read_to_string(&dest).unwrap(), "unchanged");
    fs::remove_file(dest).unwrap();
    for option in ["--force", "--yes", "--apply", "--output=ndjson"] {
        assert!(verify(run(&[TIME, option]), 64).is_empty());
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Case {
    Preview,
    Save,
    SaveRace,
    Full,
    NoCandidate,
    LateClose,
    Table,
    Old,
    OldTable,
    Minimum,
    MinimumUnreadable,
    MinimumTooEarly,
    Missing,
    MinInferred,
    Unsupported,
    Pending,
    Zero,
    Drift,
    Replacement,
    RouteChange,
    Split,
    TooLarge,
    Static,
    Denied,
    MissingTopic,
    Timeout,
    Closed,
    #[cfg(unix)]
    Interrupt,
    #[cfg(unix)]
    InterruptTable,
}

impl Case {
    fn queues_per_broker(self) -> usize {
        if self == Self::Full { 500 } else { 1 }
    }
}

fn reply(code: i32) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(code)
}

fn discovery(case: Case, request: &RemotingCommand, n: usize, a: &TcpListener, b: &TcpListener) -> RemotingCommand {
    let broker = |name: &str, l: &TcpListener| json!({"cluster":"EastTestCluster","brokerName":name,"brokerAddrs":{"0":l.local_addr().unwrap().to_string()},"enableActingMaster":false});
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":case.queues_per_broker(),"writeQueueNums":case.queues_per_broker(),"perm":6,"topicSysFlag":0});
    let body = match request.code() {
        106 => {
            json!({"brokerAddrTable":{"broker-a":broker("broker-a",a),"broker-b":broker("broker-b",b)},"clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}})
        }
        105 => {
            assert_eq!(request.ext_field("topic"), Some("InvoiceIssued"));
            if case == Case::MissingTopic {
                return reply(17);
            }
            let mut route = json!({"brokerDatas":[broker("broker-b",b),broker("broker-a",a)],"queueDatas":[queue("broker-b"),queue("broker-a")],"filterServerTable":{}});
            match case {
                Case::TooLarge => route["queueDatas"][1]["readQueueNums"] = json!(1000),
                Case::RouteChange if n == 4 => route["queueDatas"][1]["writeQueueNums"] = json!(2),
                Case::Static => {
                    route["topicQueueMappingByBroker"] = json!({"broker-a":{"topic":"InvoiceIssued","totalQueues":1,"bname":"broker-a","epoch":1,"dirty":false,"currIdMap":{}}})
                }
                Case::Split => {
                    route["brokerDatas"].as_array_mut().unwrap().pop();
                    route["queueDatas"].as_array_mut().unwrap().pop();
                }
                _ => {}
            }
            route
        }
        other => panic!("unexpected NameServer request {other}"),
    };
    reply(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn broker(case: Case, request: &RemotingCommand, n: usize, a: bool) -> RemotingCommand {
    assert_eq!(request.ext_field("topic"), Some("InvoiceIssued"));
    let id = (n - 1) % case.queues_per_broker();
    assert_eq!(request.ext_field("queueId").unwrap().parse::<usize>().unwrap(), id);
    let name = if a { "broker-a" } else { "broker-b" };
    match request.code() {
        14 => {
            assert_eq!(request.ext_field("consumerGroup"), Some("invoice-worker"));
            assert_eq!(request.ext_field("setZeroIfNotFound"), Some("false"));
            assert_eq!(request.ext_field("offsetPlanProbe"), Some("v1"));
            if case == Case::Denied {
                return reply(16);
            }
            let instance = if a { "a".repeat(32) } else { "b".repeat(32) };
            let maximum = if a { 12097 + n } else { 3837 + n };
            let mut proof = json!({"version":"v1","cluster":"EastTestCluster","broker":name,"brokerId":0,
                "role":"ASYNC_MASTER","instance":instance,"group":"invoice-worker","topic":"InvoiceIssued",
                "queueId":id,"readQueues":case.queues_per_broker(),"source":"offset_table","pending":false,"conditional":"338-v1",
                "minimum":0,"maximum":maximum});
            let mut value = Some(if a { 11800 } else { 3240 });
            if a {
                match case {
                    Case::Replacement if n == 3 => proof["instance"] = json!("c".repeat(32)),
                    Case::Drift if n == 3 => value = Some(11801),
                    Case::Zero => value = Some(0),
                    Case::Missing => value = None,
                    Case::Unsupported => proof["conditional"] = Value::Null,
                    Case::MinInferred => proof["source"] = json!("min_offset"),
                    Case::Pending => proof["pending"] = json!(true),
                    Case::Minimum | Case::MinimumUnreadable | Case::MinimumTooEarly => {
                        proof["minimum"] = json!(11200);
                        if case != Case::MinimumUnreadable {
                            proof["minimumTimestamp"] =
                                json!(1797040800000i64 - i64::from(case == Case::MinimumTooEarly));
                        }
                    }
                    _ => {}
                }
            }
            let mut response = if let Some(v) = value {
                let mut res = reply(0);
                res.add_ext_field("offset", v.to_string());
                res
            } else {
                reply(22)
            };
            if a && matches!(case, Case::Old | Case::OldTable) {
                response.add_ext_field("offsetPlanProbe", "v1");
            } else {
                response.add_ext_field("offsetPlanProof", proof.to_string());
            }
            response
        }
        29 => {
            assert_eq!(request.ext_field("timestamp"), Some("1797040800000"));
            assert_eq!(request.ext_field("boundaryType").unwrap().to_ascii_lowercase(), "lower");
            if case == Case::NoCandidate {
                return reply(0);
            }
            let mut response = reply(0);
            response.add_ext_field("offset", if a { "11200" } else { "3240" });
            response
        }
        other => panic!("unexpected Broker request {other}"),
    }
}

async fn run(case: Case, exit: i32) -> Value {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |l: &TcpListener| l.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&(settings(&addr(&ns), &addr(&a), &addr(&b)) + REFERENCES));
    let mut command = tokio::process::Command::from(fixture.command(ARGS));
    command
        .current_dir(&fixture.home)
        .arg(TIME)
        .args(["--expected-cluster", "EastTestCluster"])
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
        .env("COLUMNS", "44")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let table_output = matches!(case, Case::Table | Case::OldTable);
    #[cfg(unix)]
    let table_output = table_output || case == Case::InterruptTable;
    if !table_output {
        command.arg("--output=json");
    } else {
        command.arg("--why");
    }
    if !matches!(case, Case::Preview | Case::Table | Case::Zero | Case::Minimum) {
        command.args(["--save", FILE]);
    }
    let mut reader = if matches!(case, Case::Closed | Case::LateClose) {
        let (r, w) = std::io::pipe().unwrap();
        command.stdout(w);
        Some(r)
    } else {
        None
    };
    let child = command.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
    let limit = 3 * case.queues_per_broker();
    let seconds = if case == Case::Full { 70 } else { 12 };
    let output = tokio::time::timeout(Duration::from_secs(seconds), async {
        tokio::select! {
            output = child.wait_with_output() => output.unwrap(),
            _ = serve_frames(&ns, &mut names, 4, |req, n| {
                if case == Case::Closed || n == 4 {
                    drop(reader.take());
                }
                if case == Case::SaveRace && n == 4 {
                    fs::write(fixture.home.join(FILE), "race winner").unwrap();
                }
                #[cfg(unix)]
                if matches!(case, Case::Interrupt | Case::InterruptTable) {
                    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
                    return None;
                }
                Some(discovery(case, req, n, &a, &b))
            }) => unreachable!(),
            _ = serve_frames(&a, &mut first, limit, |req, n| {
                (case != Case::Timeout).then(|| broker(case, req, n, true))
            }) => unreachable!(),
            _ = serve_frames(&b, &mut second, limit, |req, n| Some(broker(case, req, n, false))) => unreachable!(),
        }
    })
    .await
    .unwrap();
    match case {
        Case::Closed => {
            assert_eq!(names, [106]);
            assert!(first.is_empty() && second.is_empty());
        }
        #[cfg(unix)]
        Case::Interrupt | Case::InterruptTable => {
            assert_eq!(names, [106]);
            assert!(first.is_empty() && second.is_empty());
        }
        Case::TooLarge | Case::Static | Case::Split | Case::MissingTopic => {
            assert_eq!(names, [106, 105]);
            assert!(first.is_empty() && second.is_empty());
        }
        Case::NoCandidate => {
            assert_eq!(names, [106, 105]);
            assert_eq!(first, [14, 29]);
            assert_eq!(second, [14]);
        }
        Case::Denied | Case::Timeout => {
            assert_eq!(names, [106, 105]);
            assert_eq!(first, [14]);
            assert!(second.is_empty());
        }
        Case::Drift | Case::Replacement => {
            assert_eq!(names, [106, 105]);
            assert_eq!(first, [14, 29, 14]);
            assert_eq!(second, [14, 29]);
        }
        _ => {
            assert_eq!(names, [106, 105, 106, 105]);
            let expected: Vec<_> = [14, 29, 14]
                .into_iter()
                .flat_map(|op| std::iter::repeat_n(op, case.queues_per_broker()))
                .collect();
            assert_eq!(first, expected);
            assert_eq!(second, expected);
        }
    }
    let dest = fixture.home.join(FILE);
    if case == Case::SaveRace {
        assert_eq!(fs::read_to_string(&dest).unwrap(), "race winner");
        fs::remove_file(&dest).unwrap();
    }
    assert_eq!(
        fs::read_dir(&fixture.home).unwrap().count(),
        if matches!(case, Case::Save | Case::Full) { 2 } else { 1 }
    );
    if matches!(case, Case::Closed | Case::LateClose) {
        assert!(verify(output, exit).is_empty());
        return Value::Null;
    }
    if table_output {
        assert!(
            output.stderr.is_empty(),
            "{:?}",
            String::from_utf8_lossy(&output.stderr)
        );
        let table = verify(output, exit);
        if case == Case::OldTable {
            assert!(
                table.contains("[Blocked]") && table.contains("no table proof"),
                "{table}"
            );
            assert!(!table.contains("Read the committed table"), "{table}");
            return Value::Null;
        }
        #[cfg(unix)]
        if case == Case::InterruptTable {
            assert!(table.contains("Cancelled before review"), "{table}");
            return Value::Null;
        }
        assert!(table.lines().all(|s| s.len() <= 44), "{table}");
        for phrase in [
            "[Planned]",
            "broker-a / Q00",
            "-600",
            "broker-b / Q00",
            "Skip (unchanged)",
            "Raw candidate",
            "duplicate risk",
        ] {
            assert!(table.contains(phrase), "{table}");
        }
        return Value::Null;
    }
    let report = machine(output, exit);
    assert_eq!(report["operation"], "plan.offset");
    assert!(!report.to_string().contains(&"a".repeat(32)));
    if matches!(case, Case::Save | Case::Full) {
        let text = fs::read_to_string(&dest).unwrap();
        for marker in [
            "127.0.0.1",
            "secret-marker",
            "DOCTOR_TEST_",
            &"a".repeat(32),
            &"b".repeat(32),
        ] {
            assert!(!text.contains(marker));
        }
        let review: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(review["schema"], "rocketmq.offset-review/v1");
        assert_eq!(review["queues"], report["data"]["queues"]);
        assert_eq!(review["digest"], report["data"]["savedReview"]["digest"]);
        assert_eq!(review["reviewId"], report["data"]["savedReview"]["reviewId"]);
        assert_eq!(review["digest"].as_str().unwrap().len(), 64);
        let millis = |key: &str| review[key].as_str().unwrap().parse::<i64>().unwrap();
        assert_eq!(millis("expiresAtMillis") - millis("issuedAtMillis"), 300_000);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&dest).unwrap().permissions().mode() & 0o777, 0o600);
        }
        let replay = fixture
            .command(&["snapshot", "replay"])
            .arg(&dest)
            .arg("--output=json")
            .output()
            .unwrap();
        assert_eq!(machine(replay, 64)["failures"][0]["stage"], "snapshot_format");
        fs::remove_file(dest).unwrap();
    }
    report
}

#[tokio::test]
async fn all_one_thousand_queues_fit_one_complete_review() {
    let doc = run(Case::Full, 0).await;
    let data = &doc["data"];
    assert_eq!(data["queues"].as_array().unwrap().len(), 1000);
    assert_eq!(data["rewindQueues"], 500);
    assert_eq!(data["skippedQueues"], 500);
    assert_eq!(data["impactOffsets"], "300000");
    assert_eq!(data["queues"][999]["queueId"], 499);
    assert_eq!(data["queues"][999]["broker"], "broker-b");
}

#[tokio::test]
async fn scene_13_no_writes_and_opt_in_private_review() {
    for case in [Case::Preview, Case::Save] {
        let doc = run(case, 0).await;
        let data = &doc["data"];
        assert_eq!(doc["status"], "planned");
        assert_eq!(data["remoteWrites"], 0);
        assert_eq!(data["rewindTo"], TIME);
        assert_eq!(data["utc"], "2026-12-12T02:00:00.000Z");
        assert_eq!(data["impactOffsets"], "600");
        assert_eq!(data["queues"][0]["current"], "11800");
        assert_eq!(data["queues"][0]["effective"], "11200");
        assert_eq!(data["queues"][0]["delta"], "-600");
        assert_eq!(data["queues"][1]["action"], "skip");
        assert_eq!(data["queues"][1]["effective"], "3240");
        assert_eq!(data["savedReview"].is_object(), case == Case::Save);
        if case == Case::Save {
            let mut example: Value =
                serde_json::from_str(include_str!("../../schema/examples/plan-offset.json")).unwrap();
            let review: Value =
                serde_json::from_str(include_str!("../../schema/examples/reviews/scene-13.json")).unwrap();
            assert_eq!(review["queues"], example["data"]["queues"]);
            assert_eq!(review["digest"], example["data"]["savedReview"]["digest"]);
            // The OS chooses the loopback endpoints. They change both fingerprints and the local review digest.
            example["data"]["savedReview"] = data["savedReview"].clone();
            for queue in 0..2 {
                example["data"]["queues"][queue]["masterFingerprint"] =
                    data["queues"][queue]["masterFingerprint"].clone();
            }
            assert_eq!(doc, example);
        }
    }
    run(Case::Table, 0).await;
    let forward = run(Case::Zero, 0).await;
    let row = &forward["data"]["queues"][0];
    assert_eq!(row["rawCandidate"], "11200");
    assert_eq!(row["effective"], "0");
    assert_eq!(row["forwardBlocked"], true);
}

#[tokio::test]
async fn retained_minimum_requires_matching_time_proof_before_and_after_search() {
    for case in [Case::MinimumUnreadable, Case::MinimumTooEarly] {
        let report = run(case, 70).await;
        assert_eq!(report["data"]["queues"][0]["blocker"], "unverified_minimum");
        assert!(report["data"]["queues"][0]["effective"].is_null());
        assert!(report["data"]["savedReview"].is_null());
    }
    let report = run(Case::Minimum, 0).await;
    let queue = &report["data"]["queues"][0];
    assert_eq!(queue["minimumTimestampMillis"], "1797040800000");
    assert_eq!(queue["effective"], "11200");
}

#[tokio::test]
async fn blocked_table_explains_unverified_reads_without_generic_lifecycle_errors() {
    run(Case::OldTable, 70).await;
}

#[tokio::test]
async fn observations_without_authoritative_baselines_block_the_entire_review() {
    for (case, reason) in [
        (Case::Old, "missing_proof"),
        (Case::MinInferred, "missing_proof"),
        (Case::Missing, "uncommitted"),
        (Case::Pending, "pending_reset"),
        (Case::Unsupported, "unsupported_conditional"),
    ] {
        let doc = run(case, 70).await;
        assert_eq!(doc["status"], "blocked");
        assert_eq!(doc["data"]["queues"][0]["blocker"], reason);
        assert!(doc["data"]["queues"][0]["effective"].is_null());
        assert!(doc["data"]["impactOffsets"].is_null());
        assert_eq!(doc["data"]["eligible"], false);
        assert!(doc["data"]["savedReview"].is_null());
    }
}

#[tokio::test]
async fn changed_incomplete_or_excessive_targets_are_refused() {
    for (case, stage) in [
        (Case::Replacement, "evidence_changed"),
        (Case::Drift, "evidence_changed"),
        (Case::RouteChange, "evidence_changed"),
        (Case::Split, "route_mismatch"),
        (Case::TooLarge, "target_limit"),
        (Case::Static, "static_topic"),
    ] {
        let doc = run(case, 70).await;
        assert_eq!(doc["failures"][0]["stage"], stage, "{case:?} {doc}");
    }
}

#[tokio::test]
async fn failed_or_interrupted_reads_do_not_publish() {
    for (case, code) in [
        (Case::Denied, 77),
        (Case::MissingTopic, 66),
        (Case::Timeout, 75),
        (Case::Closed, 70),
    ] {
        run(case, code).await;
    }
    run(Case::NoCandidate, 70).await;
    run(Case::LateClose, 70).await;
    let race = run(Case::SaveRace, 70).await;
    assert_eq!(race["failures"][0]["stage"], "review_save");
    assert!(race["data"]["savedReview"].is_null());
    #[cfg(unix)]
    for case in [Case::Interrupt, Case::InterruptTable] {
        run(case, 130).await;
    }
}
