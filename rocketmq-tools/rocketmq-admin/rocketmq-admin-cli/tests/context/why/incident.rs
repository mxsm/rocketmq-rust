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

//! Follow the actual arguments returned by each process, including the recording cutoff.

use std::fs;

use super::*;

const TARGET: &str = "east-test:group/order-service";
const FLIGHT: &str = "flight.rmqrec";

struct Incident {
    fixture: Fixture,
    names: TcpListener,
    a: TcpListener,
    b: TcpListener,
}

impl Drop for Incident {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.fixture.home.join(FLIGHT));
    }
}

impl Incident {
    async fn new() -> Self {
        let names = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let [ns, left, right] = [&names, &a, &b].map(|peer| peer.local_addr().unwrap().to_string());
        let mut fixture = Fixture::new(&(settings(&ns, &left, &right) + REFERENCES));
        let custom = fixture.home.join("team settings.toml");
        fs::rename(&fixture.file, &custom).unwrap();
        fixture.file = custom;
        Self { fixture, names, a, b }
    }

    async fn invoke(&self, args: &[&str]) -> Output {
        let mut child = command(&self.fixture, args);
        let pins = [(A, self.a.local_addr().unwrap()), (B, self.b.local_addr().unwrap())];
        let (mut names, mut left, mut right) = (Vec::new(), Vec::new(), Vec::new());
        // No network access is needed to inspect an empty local operation log.
        let (ns_limit, limit) = match args {
            ["record", ..] => (8, 24),
            ["ls", "queues", ..] => (1, 2),
            ["why", ..] if args.contains(&"--at") => (0, 0),
            ["why", ..] => (1, 8),
            ["diff", ..] => (1, 3),
            ["ls", "ops", ..] => (0, 0),
            _ => panic!("unexpected command {args:?}"),
        };
        tokio::select! {
            output = child.output() => output.unwrap(),
            _ = serve_frames(&self.names, &mut names, ns_limit, |request, _| {
                Some(match RequestCode::from(request.code()) {
                    RequestCode::GetRouteinfoByTopic => route(pins),
                    RequestCode::GetTopicsByCluster => {
                        assert_eq!(request.ext_field("cluster"), Some("EastTestCluster"));
                        reply(json!({"topicList":[TOPIC,"%RETRY%order-service"]}))
                    }
                    code => panic!("unexpected NameServer RPC {code:?}"),
                })
            }) => unreachable!(),
            _ = serve_frames(&self.a, &mut left, limit, |request, _| Some(broker(A, request, true, 0))) => unreachable!(),
            _ = serve_frames(&self.b, &mut right, limit, |request, n| {
                let enabled = args[0] == "record";
                let growth = i64::from(args.starts_with(&["ls", "queues"]) && n == 2);
                Some(broker(B, request, enabled, growth))
            }) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("stalled {args:?}"),
        }
    }

    async fn json(&self, args: &[&str], code: i32) -> Value {
        let mut argv = args.to_vec();
        argv.push("--output=json");
        machine(self.invoke(&argv).await, code)
    }
}

fn follow<'a>(report: &'a Value, verb: &str, path: &str) -> Vec<&'a str> {
    assert_eq!(report["next"].as_array().unwrap().len(), 1, "{report}");
    let hint = &report["next"][0];
    assert_eq!(hint["effect"], "read");
    let argv = hint["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(&argv[..2], ["rocketmq-rs", verb]);
    assert!(!argv.iter().any(|arg| arg.starts_with("--apply")));
    assert!(argv.windows(2).any(|pair| pair == ["--context-file", path]), "{argv:?}");
    argv[1..].to_vec()
}

#[tokio::test]
async fn growing_queues_lead_to_a_recorded_comparison_and_scoped_history() {
    let cluster = Incident::new().await;
    let path = cluster.fixture.file.to_str().unwrap();
    let capture = ["record", TARGET, "-o", FLIGHT, "--once", "--context-file", path];
    verify(cluster.invoke(&capture).await, 0);

    let list = [
        "ls",
        "queues",
        "--on",
        TARGET,
        "--where",
        "growth > 0",
        "--context-file",
        path,
    ];
    let queues = cluster.json(&list, 0).await;
    assert_eq!(queues["data"]["matched"], 5);
    let why = follow(&queues, "why", path);
    let diagnosis = cluster.json(&why, 0).await;
    assert_eq!(diagnosis["data"]["causes"][0]["rule"], "consumption_disabled");
    let diff = follow(&diagnosis, "diff", path);
    let from = diff.windows(2).find(|pair| pair[0] == "--from").unwrap()[1];
    let at = from.strip_prefix("flight.rmqrec@").unwrap();
    assert!(at.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(at).is_ok());

    let table = verify(cluster.invoke(&why).await, 0);
    let next = table.lines().find(|line| line.starts_with("Next")).unwrap();
    assert!(next.contains("rocketmq-rs diff") && next.contains(from), "{next}");
    assert!(
        next.contains("--context-file '") && next.contains("team settings.toml'"),
        "{next}"
    );

    // Replaying the same sample must never direct an operator back to the live group.
    let replay = cluster.json(&["why", TARGET, "--at", from], 0).await;
    let offline = replay["next"][0]["argv"].as_array().unwrap();
    assert_ne!(offline[1], "diff");
    assert!(offline.windows(2).any(|pair| pair[0] == "--at" && pair[1] == from));

    let comparison = cluster.json(&diff, 1).await;
    let rows = comparison["data"]["rows"].as_array().unwrap();
    let change = rows
        .iter()
        .find(|row| row["broker"] == B && row["field"] == "consume_enabled")
        .unwrap();
    assert_eq!(change["before"], true);
    assert_eq!(change["after"], false);
    let ops = follow(&comparison, "ls", path);
    assert_eq!(&ops[..4], ["ls", "ops", "--on", TARGET]);
    let history = cluster.json(&ops, 0).await;
    assert_eq!(history["data"]["rows"], json!([]));
    assert_eq!(history["next"], json!([]));
}
