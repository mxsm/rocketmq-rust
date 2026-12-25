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

//! A fresh process reads both samples from private loopback peers.
use std::cell::RefCell;
use std::process::{Output, Stdio};
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::{Fixture, REFERENCES, example, machine, settings, verify};

const ARGS: &[&str] = &[
    "diagnose",
    "lag",
    "--context",
    "east-test",
    "--topic",
    "OrderCreated",
    "--group",
    "order-service",
];

#[test]
fn help_and_completion_include_the_task_without_connecting() {
    let fixture = Fixture::new("invalid secret-marker");
    let help = verify(fixture.command(&["diagnose", "lag", "--help"]).output().unwrap(), 0);
    assert!(help.contains("[default: 10s]") && help.contains("possible values: 2"));
    for shell in ["bash", "fish", "zsh", "powershell"] {
        let script = verify(fixture.command(&["--generate-completion", shell]).output().unwrap(), 0);
        assert!(
            script.contains("diagnose")
                && script.contains("lag")
                && script.contains("samples")
                && script.contains("interval"),
            "{shell}"
        );
    }
}

#[test]
fn local_options_and_setup_are_fail_closed() {
    let fixture = Fixture::new(&(example() + REFERENCES));
    let run = |args: &[&str]| fixture.command(ARGS).args(args).arg("--output=json").output().unwrap();
    for args in [
        &["--samples", "3"][..],
        &["--interval", "0s"],
        &["--interval", "61s"],
        &["--interval", "-1s"],
        &["--interval", "1.5s"],
        &["--interval", "+1s"],
        &["--interval", "secret-marker"],
    ] {
        assert!(verify(run(args), 64).is_empty());
    }
    for (args, stage) in [
        (&["--samples", "2", "--interval", "60s"][..], "credentials"),
        (&["--context-file", fixture.file.to_str().unwrap()], "credentials"),
        (&["--context-file", "secret-marker"], "context"),
    ] {
        let value = machine(run(args), 64);
        assert_eq!(value["operation"], "diagnose.lag");
        assert_eq!(value["failures"][0]["stage"], stage);
    }
    for invalid in ["", "secret-marker bad", "%RETRY%order-service"] {
        let output = fixture
            .command(&[
                "diagnose",
                "lag",
                "--context",
                "east-test",
                "--topic",
                invalid,
                "--group",
                "order-service",
                "--output=json",
            ])
            .output()
            .unwrap();
        assert_eq!(machine(output, 64)["failures"][0]["stage"], "options");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Case {
    Complete,
    Flat,
    ManyFailures,
    Uncommitted,
    Sparse,
    Truncated,
    LateFailure(Option<i32>),
    Missing,
    Rewind,
    TopicAbsent,
    RetryAbsent,
    Mismatch,
    Denied,
    Timeout,
    Closed,
    ClosedOnIdentity,
    #[cfg(unix)]
    Interrupt,
}

async fn serve(
    listener: &TcpListener,
    requests: &mut Vec<i32>,
    reply: impl FnMut(&RemotingCommand, usize) -> Option<(i32, Value)>,
) {
    serve_with_limit(listener, requests, 6, reply).await
}

pub(super) async fn serve_with_limit(
    listener: &TcpListener,
    requests: &mut Vec<i32>,
    limit: usize,
    mut reply: impl FnMut(&RemotingCommand, usize) -> Option<(i32, Value)>,
) {
    serve_frames(listener, requests, limit, |request, n| {
        reply(request, n).map(|(code, body)| {
            RemotingCommand::create_response_command_with_code(code).set_body(serde_json::to_vec(&body).unwrap())
        })
    })
    .await;
}

pub(super) async fn serve_frames(
    listener: &TcpListener,
    requests: &mut Vec<i32>,
    limit: usize,
    mut reply: impl FnMut(&RemotingCommand, usize) -> Option<RemotingCommand>,
) {
    // SDK startup may establish an idle channel before the RPC channel.
    let responder = &RefCell::new(|request: &RemotingCommand| {
        requests.push(request.code());
        assert!(requests.len() <= limit);
        assert!(request.ext_fields().is_some_and(|h| h.contains_key("Signature")));
        reply(request, requests.len())
    });
    let mut sockets = FuturesUnordered::new();
    loop {
        let (mut stream, _) = tokio::select! {
            accepted = listener.accept() => accepted.unwrap(),
            _ = sockets.next(), if !sockets.is_empty() => continue,
        };
        assert!(sockets.len() < 4);
        sockets.push(async move {
            let mut input = BytesMut::new();
            loop {
                match stream.read_buf(&mut input).await {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                        ) =>
                    {
                        break;
                    }
                    Err(error) => panic!("unexpected loopback error {error}"),
                }
                while let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                    let result = responder.borrow_mut()(&request);
                    let Some(response) = result else {
                        // Lose only this reply. Count subsequent reads or accidental
                        // retries even if the client reuses the same connection.
                        continue;
                    };
                    let response = response
                        .set_opaque(request.opaque())
                        .set_remark("backend-secret-marker");
                    let frame = EncodedFrame::from_command(response).unwrap();
                    stream.write_all(&frame.into_bytes()).await.unwrap();
                }
            }
        });
    }
}

fn stats(request: &RemotingCommand, broker: &str, offsets: (u64, u64), case: Case) -> Value {
    assert_eq!(request.code(), 208);
    let headers = request.ext_fields().unwrap();
    assert_eq!(headers.get("consumerGroup").unwrap().as_str(), "order-service");
    assert_eq!(headers.get("topic").unwrap().as_str(), "OrderCreated");
    let mut offsets_by_queue = json!({});
    for queue_id in 0..queue_count(case) {
        if case == Case::Sparse && broker == "broker-a" && queue_id == 3 {
            continue;
        }
        // Four independently measured zeros put the two interesting queues last.
        let (high, commit) = match (case, queue_id) {
            (Case::Flat, _) => (42, 42),
            (Case::Uncommitted, 4) if broker == "broker-b" => (offsets.0, 0),
            (_, 4) => offsets,
            (Case::ManyFailures, _) => (42, 43),
            _ => (42, 42),
        };
        let key = json!({"brokerName":broker,"topic":"OrderCreated","queueId":queue_id}).to_string();
        offsets_by_queue[key] =
            json!({"brokerOffset":high,"consumerOffset":commit,"pullOffset":commit,"lastTimestamp":0});
    }
    json!({"offsetTable":offsets_by_queue,"consumeTps":1.0})
}

fn queue_count(case: Case) -> i32 {
    match case {
        Case::ManyFailures => 10,
        Case::Truncated => 5_001,
        _ => 5,
    }
}

/// Another test's child can hold a copy of a dropped reader until it execs, so
/// the pipe only reads as closed once the write end reports that no reader is left.
fn wait_for_no_reader(write: Option<&std::io::PipeWriter>) {
    #[cfg(unix)]
    if let Some(write) = write {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let mut fds = [PollFd::new(write, PollFlags::empty())];
            if poll(&mut fds, Some(&Timespec::default())).is_ok()
                && fds[0].revents().intersects(PollFlags::HUP | PollFlags::ERR)
            {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "the dropped reader is still open");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    #[cfg(not(unix))]
    let _ = write;
}

async fn run(case: Case, width: Option<u16>) -> Output {
    invoke(case, width, true).await
}

async fn invoke(case: Case, width: Option<u16>, why: bool) -> Output {
    with_save(case, width, why, None).await
}

pub(super) async fn with_save(case: Case, width: Option<u16>, why: bool, save: Option<&std::path::Path>) -> Output {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&(settings(&addr(&ns), &addr(&a), &addr(&b)) + REFERENCES));
    let broker = |name: &str, listener: &TcpListener| {
        json!({"cluster":"EastTestCluster","brokerName":name,
        "brokerAddrs":{"0":addr(listener)},"enableActingMaster":false})
    };
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":queue_count(case),"writeQueueNums":queue_count(case),"perm":6,"topicSysFlag":0});
    let namespace = |request: &RemotingCommand, n: usize| {
        if case == Case::Timeout {
            return None;
        }
        let body = match request.code() {
            106 => {
                let mut info = json!({"brokerAddrTable":{"broker-a":broker("broker-a",&a),"broker-b":broker("broker-b",&b)},
                    "clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}});
                if case == Case::Mismatch {
                    info["brokerAddrTable"]["broker-b"]["brokerAddrs"] = json!({"1":addr(&b)});
                }
                info
            }
            105 => {
                let retry = n % 3 == 2;
                assert_eq!(
                    request.ext_fields().unwrap().get("topic").unwrap().as_str(),
                    if retry { "%RETRY%order-service" } else { "OrderCreated" }
                );
                if matches!((case, retry), (Case::TopicAbsent, false) | (Case::RetryAbsent, true)) {
                    return Some((17, json!({})));
                }
                json!({"brokerDatas":[broker("broker-a",&a),broker("broker-b",&b)],
                    "queueDatas":[queue("broker-a"),queue("broker-b")],"filterServerTable":{}})
            }
            other => panic!("unexpected NameServer request {other}"),
        };
        Some((0, body))
    };
    let mut command = tokio::process::Command::from(fixture.command(ARGS));
    command
        .args(["--interval", "1s"])
        .kill_on_drop(true)
        .stderr(Stdio::piped())
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker");
    if let Some(path) = save {
        command
            .arg("--save")
            .arg(path)
            .env("ROCKETMQ_ADMIN_SNAPSHOT_KEY", "45".repeat(32));
    }
    if why {
        command.arg("--why");
    }
    if let Some(width) = width {
        command.env("COLUMNS", width.to_string());
    } else {
        command.arg("--output=json");
    }
    let mut reader = None;
    let mut probe = None;
    if matches!(case, Case::Closed | Case::ClosedOnIdentity) {
        let (read, write) = std::io::pipe().unwrap();
        reader = Some(read);
        probe = Some(write.try_clone().unwrap());
        command.stdout(write);
    } else {
        command.stdout(Stdio::piped());
    }
    let mut early_reader = if case == Case::ClosedOnIdentity {
        reader.take()
    } else {
        None
    };
    let child = command.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();

    let (mut discovery, mut calls_a, mut calls_b) = (vec![], vec![], vec![]);
    let output = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            output=child.wait_with_output()=>output.unwrap(),
            _=serve(&ns,&mut discovery,|request,n| {
                // Drop the reader before the normal 106 reply. No timer or
                // delay grants the child a chance to notice between calls.
                if early_reader.take().is_some() {
                    wait_for_no_reader(probe.as_ref());
                }
                namespace(request,n)
            })=>unreachable!(),
            _=serve(&a,&mut calls_a,|request,n|{
                let case = if n==1 && matches!(case,Case::LateFailure(_)) { Case::Sparse } else { case };
                let data=stats(request,"broker-a",if n==1 {(12000,11100)} else {(12100,11800)},case);
                Some((0,data))
            })=>unreachable!(),
            _=serve(&b,&mut calls_b,|request,n|{
                if case == Case::Uncommitted && request.code()==14 {
                    let headers=request.ext_fields().unwrap();
                    assert_eq!(headers.get("setZeroIfNotFound").unwrap().as_str(),"false");
                    return Some((22,json!({})));
                }
                if let (Case::LateFailure(code),2)=(case,n) {
                    assert_eq!(request.code(),208);
                    return code.map(|code|(code,json!({})));
                }
                let data=stats(request,"broker-b",match (case,n) {
                    (_,1)=>(3300,3200),
                    (Case::Rewind,_)=>(3840,3100),
                    _=>(3840,3240),
                },case);
                if case==Case::Missing && n==2 {return None;}
                if case==Case::Denied {return Some((16,json!({})));}
                #[cfg(unix)]
                if case==Case::Interrupt {
                    rustix::process::kill_process(pid,rustix::process::Signal::INT).unwrap();
                    return None;
                }
                if reader.take().is_some() {
                    wait_for_no_reader(probe.as_ref());
                }
                Some((0,data))
            })=>unreachable!(),
        }
    })
    .await
    .unwrap();
    let (lookups, rounds) = match case {
        Case::Mismatch | Case::Timeout | Case::ClosedOnIdentity => (1, 0),
        Case::TopicAbsent | Case::RetryAbsent => (3, 0),
        Case::Closed | Case::Denied | Case::ManyFailures => (3, 1),
        #[cfg(unix)]
        Case::Interrupt => (3, 1),
        _ => (6, 2),
    };
    assert_eq!(
        discovery,
        [106, 105, 105, 106, 105, 105][..lookups],
        "{case:?}: {output:?}"
    );
    assert_eq!(calls_a, vec![208; rounds], "{case:?}: {output:?}");
    if case == Case::Uncommitted {
        assert_eq!(calls_b, [208, 14, 208, 14]);
    } else {
        assert_eq!(calls_b, vec![208; rounds], "{case:?}: {output:?}");
    }
    output
}

#[tokio::test]
async fn falling_total_does_not_hide_growth_on_same_numbered_queue() {
    let value = machine(run(Case::Complete, None).await, 0);
    assert_eq!(value["status"], "complete");
    assert_eq!(
        value["scope"],
        json!({"context":"east-test","group":"order-service","topic":"OrderCreated"})
    );
    let data = &value["data"];
    assert_eq!(data["firstTotalLag"], "1000");
    assert_eq!(data["totalLag"], "900");
    assert_eq!(data["lagDelta"], "-100");
    assert!(data["totalInflight"].is_null());
    let seconds = data["intervalSeconds"].as_f64().unwrap();
    assert!(seconds >= 1.0);
    assert!((seconds * data["ratePerSecond"].as_f64().unwrap() + 100.0).abs() < 1e-8);
    let hot = &data["rows"][0];
    assert_eq!(hot["broker"], "broker-b");
    assert_eq!(hot["queueId"], 4);
    assert_eq!(hot["rank"], 1);
    assert_eq!(hot["firstLag"], "100");
    assert_eq!(hot["lag"], "600");
    assert_eq!(hot["brokerDelta"], "540");
    assert_eq!(hot["commitDelta"], "40");
    assert_eq!(hot["lagDelta"], "500");
    assert_eq!(hot["share"], 2.0 / 3.0);
    assert!((seconds * hot["ratePerSecond"].as_f64().unwrap() - 500.0).abs() < 1e-8);
    assert_eq!(data["rows"][1]["broker"], "broker-a");
    assert_eq!(data["rows"][1]["queueId"], 4);
    assert!(data["rows"][1]["rank"].is_null());
    for sample in data["samples"].as_array().unwrap() {
        assert_eq!(sample["attempted"], 5);
        assert_eq!(sample["succeeded"], 5);
        assert_eq!(sample["expectedQueues"], "10");
        assert_eq!(sample["observedQueues"], 10);
    }
}

#[tokio::test]
async fn measured_zero_is_not_a_hotspot_or_a_missing_value() {
    let value = machine(run(Case::Flat, None).await, 0);
    assert_eq!(value["status"], "complete");
    let data = &value["data"];
    assert_eq!(data["totalLag"], "0");
    assert_eq!(data["ratePerSecond"], 0.0);
    assert!(data["changeRatio"].is_null());
    for row in data["rows"].as_array().unwrap() {
        assert!(row["rank"].is_null() && row["share"].is_null());
        assert_eq!(row["lag"], "0");
    }
}

#[tokio::test]
async fn omitted_failure_details_stop_retry_without_losing_valid_rows() {
    let value = machine(run(Case::ManyFailures, None).await, 70);
    assert_eq!(value["status"], "partial");
    assert_eq!(value["data"]["firstObservedLag"], "1000");
    assert!(value["data"]["totalLag"].is_null());
    assert_eq!(value["coverage"]["truncated"], false);
    assert_eq!(value["failures"].as_array().unwrap().len(), 16);
    assert_eq!(value["data"]["samples"][0]["failureCount"], 18);
    assert!(
        value["warnings"]
            .as_array()
            .unwrap()
            .contains(&json!("failure_details_truncated"))
    );
}

#[tokio::test]
async fn missing_peer_keeps_local_rate_but_no_group_total_or_ranking() {
    let value = machine(run(Case::Missing, None).await, 70);
    let example: Value = serde_json::from_str(include_str!("../../schema/examples/diagnose-lag-partial.json")).unwrap();
    for (field, expected) in example.as_object().unwrap() {
        if field != "data" {
            assert_eq!(value[field], *expected);
        }
    }
    let data = &value["data"];
    assert_eq!(data["observedLag"], "300");
    assert_eq!(data["firstTotalLag"], "1000");
    assert!(data["totalLag"].is_null() && data["ratePerSecond"].is_null());
    assert_eq!(data["samples"][1]["succeeded"], 4);
    let a = &data["rows"][0];
    assert_eq!(a["broker"], "broker-a");
    assert_eq!(a["lagDelta"], "-600");
    assert!(a["ratePerSecond"].as_f64().unwrap() < 0.0);
    let b = &data["rows"][1];
    assert_eq!(b["broker"], "broker-b");
    assert_eq!(b["queueId"], 4);
    assert_eq!(b["reason"], "missing");
    assert!(b["lag"].is_null());
    for row in data["rows"].as_array().unwrap() {
        assert!(row["rank"].is_null() && row["share"].is_null());
    }
}

#[tokio::test]
async fn warning_for_verified_uncommitted_queue_preserves_coverage() {
    let value = machine(run(Case::Uncommitted, None).await, 70);
    assert_eq!(value["data"]["samples"][1]["observedQueues"], 10);
    assert_eq!(value["warnings"], json!(["uncommitted"]));
    assert_eq!(value["failures"], json!([]));
}

#[tokio::test]
async fn warning_for_retention_limit_preserves_pre_limit_counts() {
    let value = machine(run(Case::Truncated, None).await, 70);
    assert_eq!(value["coverage"]["truncated"], true);
    assert_eq!(value["data"]["samples"][1]["observedQueues"], 10_002);
    assert_eq!(value["warnings"], json!(["truncated"]));
}

#[tokio::test]
async fn warning_for_sparse_reply_does_not_label_a_later_broker_failure() {
    let value = machine(run(Case::LateFailure(Some(16)), None).await, 77);
    assert_eq!(value["data"]["samples"][0]["observedQueues"], 9);
    assert_eq!(value["warnings"], json!(["missing_queues", "permission_denied"]));
    assert_eq!(
        value["failures"],
        json!([{"target":"broker-b","stage":"sample","retryable":false}])
    );
    for (code, exit, reason) in [
        (Some(16), 77, "permission denied"),
        (Some(1), 70, "source unavailable"),
        (None, 70, "source timeout"),
    ] {
        let text = verify(run(Case::LateFailure(code), Some(80)).await, exit);
        assert!(text.contains(&format!("broker-b / sample ({reason})")), "{text}");
    }
}

#[tokio::test]
async fn rewind_keeps_snapshots_without_any_rates() {
    let value = machine(run(Case::Rewind, None).await, 0);
    assert_eq!(value["status"], "snapshot_only");
    let data = &value["data"];
    assert_eq!(data["totalLag"], "1040");
    assert!(data["lagDelta"].is_null() && data["ratePerSecond"].is_null());
    let b = &data["rows"][0];
    assert_eq!(b["reason"], "commit_rewind");
    assert_eq!(b["lag"], "740");
    assert_eq!(b["firstCommit"], "3200");
    assert_eq!(b["commit"], "3100");
    for row in data["rows"].as_array().unwrap() {
        for key in [
            "rank",
            "share",
            "brokerDelta",
            "commitDelta",
            "lagDelta",
            "ratePerSecond",
        ] {
            assert!(row[key].is_null());
        }
    }
}

#[tokio::test]
async fn first_round_terminal_errors_never_schedule_another_round() {
    for (case, code, stage) in [
        (Case::TopicAbsent, 66, "topic_route"),
        (Case::RetryAbsent, 70, "retry_route"),
        (Case::Mismatch, 70, "identity"),
        (Case::Denied, 77, "sample"),
        (Case::Timeout, 75, "identity"),
    ] {
        let value = machine(run(case, None).await, code);
        assert_eq!(value["failures"][0]["stage"], stage);
        assert_eq!(value["data"]["samples"].as_array().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn closed_reader_before_identity_reply_stops_route_dispatch() {
    assert!(verify(run(Case::ClosedOnIdentity, None).await, 70).is_empty());
}

#[tokio::test]
async fn default_partial_table_uses_only_observed_causes_for_next_steps() {
    for (case, expected, next) in [
        (Case::Truncated, "Sample truncated", "queue count"),
        (Case::Uncommitted, "no committed offset", "consumer activity"),
        (Case::Sparse, "fewer queues", "topic route"),
        (Case::Missing, "source timeout", "broker connectivity"),
    ] {
        let text = verify(invoke(case, Some(80), false).await, 70);
        assert!(text.contains(expected), "{text}");
        assert!(
            text.lines().any(|line| line.starts_with("Next") && line.contains(next)),
            "{text}"
        );
        assert!(
            !text.contains("Check missing sources") && !text.contains("Sample 1"),
            "{text}"
        );
    }
}

#[tokio::test]
async fn closure_stops_before_second_round_without_writing_a_probe() {
    let output = run(Case::Closed, None).await;
    assert!(verify(output, 70).is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn interrupt_during_first_round_returns_one_document() {
    let value = machine(run(Case::Interrupt, None).await, 130);
    assert_eq!(value["status"], "cancelled");
    assert_eq!(value["coverage"]["observedSources"], 1);
}

#[tokio::test]
async fn tables_fit_and_explain_the_evidence() {
    for (case, width, code, fields) in [
        (
            Case::Complete,
            80,
            0,
            &["[Watch]", "broker-b / Q04", "Broker +540", "Share 66.7%"][..],
        ),
        (Case::Rewind, 46, 0, &["[Check]", "Consumer 3200 -> 3100"]),
        (
            Case::Missing,
            80,
            70,
            &["[Partial]", "missing", "300 offsets", "source timeout"],
        ),
    ] {
        let text = verify(run(case, Some(width)).await, code);
        assert!(text.lines().all(|line| line.len() <= usize::from(width)), "{text}");
        for field in fields {
            assert!(text.contains(field), "{text}");
        }
        assert_eq!(text.contains("/s"), case != Case::Rewind);
    }
}
