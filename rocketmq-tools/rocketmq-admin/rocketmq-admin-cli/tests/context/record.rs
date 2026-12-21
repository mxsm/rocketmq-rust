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

//! A signed narrow read, a durable sample, and a fresh recording process.

use std::fs;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;

use super::{Fixture, REFERENCES, loopback::serve, settings, verify};

#[tokio::test]
async fn kill_after_the_first_estimate_and_restart_in_the_same_private_directory() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let [ns_addr, a_addr, b_addr] = [&ns, &a, &b].map(|peer| peer.local_addr().unwrap().to_string());
    let fixture = Fixture::new(&(settings(&ns_addr, &a_addr, &b_addr) + REFERENCES));
    let path = fixture.home.join("flight.rmqrec");
    let run = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        cmd.args(["record", "east-test:queue/Orders@broker-a:0", "--every", "1h", "-o"])
            .arg(&path)
            .arg("--context-file")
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
        cmd
    };
    let queue = json!({"topic":"Orders","brokerName":"broker-a","queueId":0}).to_string();
    let mut seen = Vec::new();
    let requests = async {
        let mut first = run().spawn().unwrap();
        let mut lines = BufReader::new(first.stdout.take().unwrap()).lines();
        assert!(lines.next_line().await.unwrap().unwrap().contains("reads=1"));
        let estimate = lines.next_line().await.unwrap().unwrap();
        assert!(estimate.contains("bytes/hour") && !estimate.contains("secret-marker"));
        first.kill().await.unwrap();
        let result = run().arg("--once").output().await.unwrap();
        assert_eq!(verify(result, 0).lines().count(), 2);
    };
    tokio::select! {
        () = requests => {},
        _ = serve(&a,&mut seen,true,|code|{
            assert_eq!(code,202);
            Some((0,json!({"topicPutTps":0.0,"offsetTable":{(queue.clone()): {
                "minOffset":1,"maxOffset":9,"lastUpdateTimestamp":12345,"body":"secret-marker"
            }},"properties":{"key":"secret-marker"}})))
        }) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(25)) => panic!("recording stalled"),
    }
    assert_eq!(seen, [202, 202]);
    let segments: Vec<_> = fs::read_dir(&path)
        .unwrap()
        .map(|p| p.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "jsonl"))
        .collect();
    assert_eq!(segments.len(), 2);
    for file in segments {
        let body = fs::read_to_string(file).unwrap();
        assert!(!body.contains("secret-marker") && !body.contains("DOCTOR_TEST_"));
        let data: Vec<Value> = body.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(data.len(), 3);
        assert_eq!(data[0]["format"], "v1");
        assert_eq!(data[0]["environment"], "east-test");
        assert_eq!(data[0]["interval_ms"], 3_600_000);
        assert_eq!(data[1]["calls"], 1);
        assert_eq!(data[2]["q"], "query_topic_stats_pinned");
        assert_eq!(data[2]["ok"]["data"]["queues"][0]["max_offset"], 9);
    }
    fs::remove_dir_all(path).unwrap();
}
