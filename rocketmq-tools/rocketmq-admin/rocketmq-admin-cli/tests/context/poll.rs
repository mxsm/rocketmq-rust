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

//! Signed object polling against two pinned Brokers with a one-sample call budget.

use std::process::{Output, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;

use super::{Fixture, REFERENCES, lag::serve_with_limit, machine, settings, verify};

#[tokio::test]
async fn wait_checks_the_total_once_and_emits_one_final_result() {
    let result = machine(run(Case::Met).await, 0);
    assert_eq!(result["operation"], "wait");
    assert_eq!(result["status"], "complete");
    assert_eq!(result["scope"]["context"], "east-test");
    let data = &result["data"];
    assert_eq!(data["sample"], 1);
    assert_eq!(data["condition"], "true");
    assert_eq!(data["heldMs"], 0);
    assert!(data["elapsedMs"].is_u64());
    assert_eq!(data["rows"][0]["fields"]["lag"], 42);
}

#[tokio::test]
async fn wait_rejects_an_insufficient_budget_before_either_broker_read() {
    let result = machine(run(Case::Budget).await, 64);
    assert_eq!(result["status"], "invalid");
    assert!(result["error"].as_str().unwrap().contains("--max-calls"));
}

#[cfg(unix)]
#[tokio::test]
async fn wait_interrupt_during_a_pending_read_is_cancelled_even_before_sample_one() {
    let result = machine(run(Case::Interrupt).await, 130);
    assert_eq!(result["operation"], "wait");
    assert_eq!(result["status"], "cancelled");
    assert_eq!(result["data"]["condition"], "unknown");
}

#[tokio::test]
async fn watch_flushes_one_record_to_a_pipe_and_stops_when_the_reader_closes() {
    let frame = watch_frame(run(Case::Closed).await, 70);
    assert_eq!(frame["status"], "complete");
    assert_eq!(frame["exitCode"], 0);
    assert_eq!(frame["data"]["rows"][0]["fields"]["lag"], 42);
}

#[tokio::test]
async fn watch_preserves_unknown_lag_in_the_last_frame_without_a_summary() {
    // Interrupt after the first line on Unix. Elsewhere, close the pipe.
    let frame = watch_frame(run(Case::Missing).await, if cfg!(unix) { 130 } else { 70 });
    assert_eq!(frame["status"], "partial");
    assert_eq!(frame["exitCode"], 70);
    assert!(!frame["unknown"].as_array().unwrap().is_empty());
    let row = &frame["data"]["rows"][0];
    assert_eq!(row["unknown"], json!(["lag"]));
    assert_eq!(row["fields"].get("lag"), Some(&Value::Null));
}

fn watch_frame(output: Output, exit: i32) -> Value {
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = verify(output, exit);
    assert!(!text.contains("127.0.0.1") && !text.contains('\x1b'));
    assert_eq!(text.lines().count(), 1);
    assert!(text.ends_with('\n'));
    let frame: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(frame["schema"], "rocketmq.admin/v1");
    assert_eq!(frame["operation"], "watch");
    assert_eq!(frame["scope"]["context"], "east-test");
    assert_eq!(frame["data"]["sample"], 1);
    assert!(frame["data"]["elapsedMs"].is_u64());
    frame
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Met,
    Budget,
    Closed,
    Missing,
    #[cfg(unix)]
    Interrupt,
}

fn batch(name: &str, lag: usize) -> Value {
    let queue = json!({"topic":"Orders", "brokerName":name, "queueId":0}).to_string();
    let stats = |diff: usize| {
        json!({"consumeTps":0.0, "offsetTable":{(queue.clone()):{
            "brokerOffset":diff + 4, "consumerOffset":4, "pullOffset":4, "lastTimestamp":0
        }}})
    };
    // The Broker-wide total includes unrelated traffic.
    json!({
        "consumeStatsList":[{"other":[stats(5000)]}, {"order-service":[stats(lag)]}],
        "totalDiff":5000 + lag, "totalInflightDiff":0
    })
}

async fn run(case: Case) -> Output {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let [ns_addr, a_addr, b_addr] = [&ns, &a, &b].map(|peer| peer.local_addr().unwrap().to_string());
    let fixture = Fixture::new(&(settings(&ns_addr, &a_addr, &b_addr) + REFERENCES));
    let watch = matches!(case, Case::Closed | Case::Missing);
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    command
        .arg(if watch { "watch" } else { "wait" })
        .arg("east-test:group/order-service")
        .args(["--max-calls", if case == Case::Budget { "1" } else { "2" }])
        .args(["--interval", "30s", "--context-file"])
        .arg(&fixture.file)
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE")
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if !watch {
        command.args(["--until", "lag < 100", "--timeout", "1m", "--output=json"]);
    }
    let mut child = command.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    let capture = async {
        if !watch {
            return child.wait_with_output().await.unwrap();
        }
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut bytes = Vec::new();
        reader.read_until(b'\n', &mut bytes).await.unwrap();
        #[cfg(unix)]
        if case == Case::Missing {
            use tokio::io::AsyncReadExt;
            rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
            reader.read_to_end(&mut bytes).await.unwrap();
        }
        drop(reader);
        let mut output = child.wait_with_output().await.unwrap();
        output.stdout = bytes;
        output
    };
    let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
    let output = tokio::select! {
        result = capture => result,
        _ = serve_with_limit(&ns, &mut names, 0, |_, _| unreachable!()) => unreachable!(),
        _ = serve_with_limit(&a, &mut first, 1, |_, _| {
            #[cfg(unix)]
            if case == Case::Interrupt {
                rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
                return None;
            }
            Some((0, batch("broker-a", 10)))
        }) => unreachable!(),
        _ = serve_with_limit(&b, &mut second, 1, |_, _| {
            #[cfg(unix)]
            if case == Case::Interrupt {
                return None;
            }
            if case == Case::Missing {
                return Some((0, json!({"consumeStatsList":[], "totalDiff":0, "totalInflightDiff":0})));
            }
            Some((0, batch("broker-b", 32)))
        }) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("polling stalled {case:?}"),
    };
    match case {
        Case::Budget => assert!(first.is_empty() && second.is_empty()),
        #[cfg(unix)]
        Case::Interrupt => assert_eq!(first, [317]),
        _ => assert_eq!((first, second), (vec![317], vec![317]), "{output:?}"),
    }
    output
}
