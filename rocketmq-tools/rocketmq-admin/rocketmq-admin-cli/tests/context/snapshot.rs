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

//! Real CLI process handoffs. The only live reads go to the existing
//! short-lived signed loopback harness.
use super::{
    Fixture, example,
    lag::{Case, with_save},
    machine, verify,
};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;

const BEFORE: &str = "schema/examples/snapshots/before.json";
const AFTER: &str = "schema/examples/snapshots/after.json";
const PARTIAL: &str = "schema/examples/snapshots/partial.json";
const BAD_MAPPING: &str = "schema/examples/snapshots/incompatible.json";

fn offline(args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    cmd.args(args)
        .env("rocketmq.serialize.type", "secret-marker")
        .env("ROCKETMQ_ACL_ACCESS_KEY", "secret-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ADMIN_SNAPSHOT_KEY")
        .env("HOME", "secret-marker")
        .env("USERPROFILE", "secret-marker");
    cmd
}

fn replay(path: &Path, code: i32) -> Value {
    machine(
        offline(&["snapshot", "replay", "--output=json"])
            .arg(path)
            .output()
            .unwrap(),
        code,
    )
}

#[test]
fn snapshot_diff_is_local_compares_latest_only_and_never_manufactures_rates() {
    let args = ["snapshot", "diff", BEFORE, AFTER, "--why"];
    let report = machine(offline(&args).arg("--output=json").output().unwrap(), 0);
    assert_eq!(report["operation"], "snapshot.diff");
    assert_eq!(report["status"], "complete");
    let data = &report["data"];
    assert_eq!(data["windowIds"], json!(["sample-01", "sample-02"]));
    assert_eq!(data["timeBasis"], "utc");
    assert_eq!(data["utcDeltaMs"], "10000");
    assert_eq!(data["firstTotalLag"], "1000");
    assert_eq!(data["totalLag"], "900");
    assert_eq!(data["lagDelta"], "-100");
    assert!(data["intervalSeconds"].is_null() && data["ratePerSecond"].is_null());
    for (i, (first, last, delta)) in [("900", "300", "-600"), ("100", "600", "500")].into_iter().enumerate() {
        let row = &data["rows"][i];
        assert_eq!(row["queueId"], 4);
        assert_eq!(row["firstLag"], first);
        assert_eq!(row["lag"], last);
        assert_eq!(row["lagDelta"], delta);
        assert!(row["ratePerSecond"].is_null());
    }
    for width in [41, 80, 132] {
        let text = verify(offline(&args).env("COLUMNS", width.to_string()).output().unwrap(), 0);
        assert!(text.lines().all(|line| line.len() <= width), "{text}");
        for marker in [
            "Offline comparison",
            "900 -> 300",
            "-600",
            "+500",
            "1000 -> 900",
            "sample-01",
            "sample-02",
        ] {
            assert!(text.contains(marker), "{text}");
        }
    }
    let bad = machine(
        offline(&["snapshot", "diff", BEFORE, BAD_MAPPING, "--output=json"])
            .output()
            .unwrap(),
        64,
    );
    assert_eq!(bad["failures"][0]["stage"], "snapshot_mapping");
    assert!(bad["data"].is_null());
    let report = replay(Path::new(AFTER), 0);
    assert_eq!(report["data"]["ratePerSecond"], -10.0);
    assert_eq!(report["data"]["timeBasis"], "monotonic");
    let report = replay(Path::new(PARTIAL), 70);
    assert_eq!(report["status"], "partial");
    assert_eq!(report["data"]["observedLag"], "300");
    assert_eq!(report["coverage"]["observedSources"], 1);
    assert_eq!(report["warnings"][0], "source_timeout");
    assert!(report["data"]["totalLag"].is_null());
    for args in [
        &["apply", AFTER][..],
        &["snapshot", "apply", AFTER],
        &["snapshot", "replay", AFTER, "--output=ndjson"],
    ] {
        assert!(verify(offline(args).output().unwrap(), 64).is_empty());
    }
}

#[test]
fn snapshot_preflight_has_no_network_and_never_overwrites() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("secret-marker 交接.json");
    let mut cmd = fixture.command(&[
        "diagnose",
        "lag",
        "--context",
        "east-test",
        "--group",
        "billing",
        "--topic",
        "Orders",
        "--output=json",
        "--save",
    ]);
    cmd.arg(&path)
        .env("rocketmq.serialize.type", "invalid")
        .env_remove("ROCKETMQ_ADMIN_SNAPSHOT_KEY");
    assert_eq!(
        machine(cmd.output().unwrap(), 64)["failures"][0]["stage"],
        "snapshot_key"
    );
    for bad in ["secret-marker".to_string(), "ef".repeat(31), "g".repeat(64)] {
        cmd.env("ROCKETMQ_ADMIN_SNAPSHOT_KEY", bad);
        assert_eq!(
            machine(cmd.output().unwrap(), 64)["failures"][0]["stage"],
            "snapshot_key"
        );
        assert!(!path.exists());
    }
    let reused =
        Fixture::new(&(example() + super::REFERENCES).replace("DOCTOR_TEST_ACCESS", "ROCKETMQ_ADMIN_SNAPSHOT_KEY"));
    cmd.env("ROCKETMQ_ADMIN_SNAPSHOT_KEY", "ab".repeat(32))
        .env("USERPROFILE", &reused.home)
        .env("HOME", &reused.home);
    assert_eq!(
        machine(cmd.output().unwrap(), 64)["failures"][0]["stage"],
        "snapshot_key"
    );
    cmd.env("USERPROFILE", &fixture.home).env("HOME", &fixture.home);
    fs::write(&path, b"preserve").unwrap();
    cmd.env("ROCKETMQ_ADMIN_SNAPSHOT_KEY", "ef".repeat(32));
    assert_eq!(
        machine(cmd.output().unwrap(), 70)["failures"][0]["stage"],
        "snapshot_save"
    );
    assert_eq!(fs::read(&path).unwrap(), b"preserve");
    fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn snapshot_save_round_trips_all_queues_without_private_strings() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("secret-marker 交接.json");
    for (case, code) in [
        (Case::Complete, 0),
        (Case::Rewind, 0),
        (Case::Uncommitted, 70),
        (Case::Missing, 70),
        (Case::Truncated, 70),
    ] {
        let live = machine(with_save(case, None, true, Some(&path)).await, code);
        let text = fs::read_to_string(&path).unwrap();
        for marker in [
            "127.0.0.1",
            "broker-a",
            "broker-b",
            "east-test",
            "EastTestCluster",
            "order-service",
            "OrderCreated",
            "DOCTOR_TEST_",
            "secret-marker",
            &"45".repeat(32),
        ] {
            assert!(!text.contains(marker), "{case:?}");
        }
        let saved: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(saved["windowId"], live["data"]["savedWindowId"]);
        assert_eq!(
            saved["samples"][1]["queues"].as_array().unwrap().len(),
            match case {
                Case::Missing => 5,
                Case::Truncated => 10000,
                _ => 10,
            }
        );
        let played = replay(&path, code);
        assert_eq!(played["status"], live["status"]);
        assert_eq!(played["coverage"], live["coverage"]);
        for field in [
            "totalLag",
            "firstTotalLag",
            "observedLag",
            "lagDelta",
            "ratePerSecond",
            "samples",
        ] {
            assert_eq!(played["data"][field], live["data"][field], "{case:?}: {field}");
        }
        if case == Case::Rewind {
            assert!(played["warnings"].as_array().unwrap().contains(&json!("commit_rewind")));
            assert!(
                played["data"]["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|row| row["lagDelta"].is_null())
            );
        }
        fs::remove_file(&path).unwrap();
    }
    for (case, code) in [
        (Case::ClosedOnIdentity, 70),
        (Case::Denied, 77),
        (Case::TopicAbsent, 66),
    ] {
        verify(with_save(case, None, false, Some(&path)).await, code);
        assert!(!path.exists());
    }
    assert_eq!(fs::read_dir(&fixture.home).unwrap().count(), 1);
}

#[test]
fn snapshot_reader_rejects_untrusted_shape_and_changed_identity() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("secret-marker.json");
    let text = fs::read_to_string(AFTER).unwrap();
    let base: Value = serde_json::from_str(&text).unwrap();
    for (field, bad) in [
        ("/kind", json!("review")),
        ("/kind", json!("receipt")),
        ("/schema", json!("v2")),
        ("/rules", json!("future")),
        ("/scope/topic", json!("secret-marker")),
        ("/windowId", json!("secret-marker")),
        ("/samples/0/queues/0/queueId", json!(1)),
        ("/samples/0/reads/identity", json!([1, 1])),
        ("/samples/0/brokers/0/source", json!({"observed":null})),
        ("/samples/0/queues/0/commit", json!("042")),
        ("/samples/0/queues/0/brokerOffset", json!("9223372036854775808")),
        ("/samples/0/queues/0/inflight", json!("0")),
        ("/samples/0/failureCount", json!(1)),
        ("/samples/1/startNs", json!("0")),
        ("/samples/1/startNs", json!("40000000")),
        ("/samples/1/startNs", json!("999999999")),
        ("/samples/0/reads/statistics/succeeded", json!(1)),
        ("/samples/0/brokers/0/observed", json!(4)),
        ("/samples/0/sourceSkewNs", json!("0")),
        ("/samples/0/routeId", Value::Null),
    ] {
        let mut data = base.clone();
        *data.pointer_mut(field).unwrap() = bad;
        fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();
        assert_eq!(replay(&path, 64)["failures"][0]["stage"], "snapshot_format", "{field}");
    }
    for corrupt in [
        text.replacen(r#""kind":"#, r#""kind":"lag","kind":"#, 1),
        text.replacen(r#""brokerOffset":"#, r#""body":"secret-marker","brokerOffset":"#, 1),
        "{".into(),
    ] {
        fs::write(&path, corrupt).unwrap();
        replay(&path, 64);
    }
    for (from, to, stage) in [
        ("route-888", "route-999", "snapshot_route"),
        ("group-222", "group-333", "snapshot_scope"),
    ] {
        fs::write(&path, text.replace(from, to)).unwrap();
        let report = machine(
            offline(&["snapshot", "diff", BEFORE, "--output=json"])
                .arg(&path)
                .output()
                .unwrap(),
            64,
        );
        assert_eq!(report["failures"][0]["stage"], stage);
    }
    fs::File::create(&path).unwrap().set_len(8 * 1024 * 1024 + 1).unwrap();
    replay(&path, 64);
    fs::remove_file(&path).unwrap();
}

#[test]
fn snapshot_rejects_impossible_counts_but_can_replay_a_missing_route() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("lost-route.json");
    let mut partial: Value = serde_json::from_str(&fs::read_to_string(PARTIAL).unwrap()).unwrap();
    for (field, bad) in [
        ("/samples/1/reads/statistics/succeeded", json!(2)),
        ("/samples/1/failures/0/stage", json!("identity")),
        ("/samples/1/failures/0/kind", json!("uncommitted")),
        ("/samples/1/queues/0/commit", json!("unknown")),
        ("/samples/1/queues/0/brokerOffset", Value::Null),
        (
            "/samples/1/failures/0/broker",
            partial["samples"][1]["brokers"][0]["broker"].clone(),
        ),
        ("/samples/1/queues/1/commit", json!("800")),
    ] {
        let mut corrupted = partial.clone();
        *corrupted.pointer_mut(field).unwrap() = bad;
        fs::write(&path, serde_json::to_vec(&corrupted).unwrap()).unwrap();
        replay(&path, 64);
    }
    let last = &mut partial["samples"][1];
    last["queues"] = json!([]);
    last["brokers"] = json!([]);
    last["routeId"] = Value::Null;
    last["sourceSkewNs"] = Value::Null;
    last["reads"]["statistics"] = json!({"attempted":0,"succeeded":0});
    last["reads"]["topicRoute"]["succeeded"] = json!(0);
    last["failures"] = json!([{"stage":"topic_route","broker":null,"queueId":null,"kind":"timeout"}]);
    fs::write(&path, serde_json::to_vec(&partial).unwrap()).unwrap();
    let replayed = replay(&path, 75);
    assert!(
        replayed["warnings"]
            .as_array()
            .unwrap()
            .contains(&json!("missing_identity"))
    );
    assert_eq!(replayed["data"]["firstTotalLag"], "1000");
    assert!(replayed["data"]["lagDelta"].is_null());
    let rejected = machine(
        offline(&["snapshot", "diff", BEFORE, "--output=json"])
            .arg(&path)
            .output()
            .unwrap(),
        64,
    );
    assert_eq!(rejected["failures"][0]["stage"], "snapshot_route");
    for (kind, attempted, succeeded, elapsed, code) in [
        ("timeout", 1, 1, "2040000000", 64),
        ("denied", 0, 0, "8000000000", 64),
        ("timeout", 0, 0, "2040000000", 64),
        ("timeout", 0, 0, "8000000000", 75),
        ("mismatch", 1, 0, "2040000000", 64),
        ("mismatch", 1, 1, "2040000000", 70),
    ] {
        let last = &mut partial["samples"][1];
        last["failures"][0]["kind"] = json!(kind);
        last["reads"]["topicRoute"] = json!({"attempted": attempted, "succeeded": succeeded});
        last["elapsedNs"] = json!(elapsed);
        fs::write(&path, serde_json::to_vec(&partial).unwrap()).unwrap();
        replay(&path, code);
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_checks_elapsed_time_and_retry_membership_for_replay_and_diff() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("timing.json");
    let save = |value: &Value| fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
    let mut window: Value = serde_json::from_str(&fs::read_to_string(AFTER).unwrap()).unwrap();
    let first = &mut window["samples"][0];
    first["elapsedNs"] = json!("0");
    first["sourceSkewNs"] = json!("0");
    for broker in first["brokers"].as_array_mut().unwrap() {
        broker["elapsedNs"] = json!("0");
    }
    window["samples"][1]["startNs"] = json!("1");
    save(&window);
    replay(&path, 64);
    window["samples"][1]["startNs"] = json!("1000000000");
    save(&window);
    replay(&path, 0);
    let end = &mut window["samples"][1];
    end["failureCount"] = json!(1);
    end["failures"] = json!([{"stage":"statistics","broker":null,"queueId":null,"kind":"timeout"}]);
    save(&window);
    replay(&path, 64);
    // A final sort crossing the full per-round budget records this failure.
    window["samples"][1]["elapsedNs"] = json!("8000000000");
    save(&window);
    replay(&path, 70);

    let mut window: Value = serde_json::from_str(&fs::read_to_string(PARTIAL).unwrap()).unwrap();
    let end = &mut window["samples"][1];
    end["brokers"][1]["source"] = json!("outside_retry_route");
    end["failures"][0]["stage"] = json!("retry_route");
    end["failures"][0]["kind"] = json!("outside_retry_route");
    end["reads"]["statistics"]["attempted"] = json!(1);
    save(&window);
    replay(&path, 64);
    // A changed route between rounds can explain a changed membership.
    // The two latest observations still contradict each other.
    window["samples"][0]["routeId"] = json!(format!("route-{}", "7".repeat(64)));
    save(&window);
    replay(&path, 70);
    let diff = machine(
        offline(&["snapshot", "diff", BEFORE, "--output=json"])
            .arg(&path)
            .output()
            .unwrap(),
        64,
    );
    assert_eq!(diff["failures"][0]["stage"], "snapshot_route");
    fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_unknown_requires_matching_evidence_or_interrupted_verification() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("offset.json");
    let check = |value: &Value, code| {
        fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
        replay(&path, code);
    };
    let mut window: Value = serde_json::from_str(&fs::read_to_string(PARTIAL).unwrap()).unwrap();
    window["samples"][1]["queues"][0]["commit"] = json!("unknown");
    // The second broker's timeout can interrupt the first broker's
    // zero verification only when the full round budget is exhausted.
    check(&window, 64);
    window["samples"][1]["elapsedNs"] = json!("8000000000");
    check(&window, 70);
    let end = &mut window["samples"][1];
    end["elapsedNs"] = json!("2040000000");
    end["failureCount"] = json!(2);
    let broker = end["queues"][0]["broker"].clone();
    end["failures"].as_array_mut().unwrap().push(json!({
        "broker":broker,"queueId":0,"stage":"commit","kind":"offset_changed"
    }));
    check(&window, 64);
    window["samples"][1]["reads"]["commit"] = json!({"attempted":1,"succeeded":1});
    check(&window, 70);
    window["samples"][1]["failures"][1]["kind"] = json!("timeout");
    check(&window, 64);
    window["samples"][1]["reads"]["commit"]["succeeded"] = json!(0);
    check(&window, 70);
    fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_distinguishes_brokers_with_shared_prefix_without_why() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("prefix.json");
    let text = fs::read_to_string(AFTER).unwrap().replace("brk-bbbbbb", "brk-aaaaaa");
    fs::write(&path, text).unwrap();
    let text = verify(
        offline(&["snapshot", "replay"])
            .arg(&path)
            .env("COLUMNS", "80")
            .output()
            .unwrap(),
        0,
    );
    assert!(
        text.contains("brk-aaaaaaa / Q04") && text.contains("brk-aaaaaab / Q04"),
        "{text}"
    );
    fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_accepts_exhausted_probe_budget_with_or_without_omitted_details() {
    let fixture = Fixture::new(&example());
    let path = fixture.home.join("limits.json");
    for omitted_probes in [1, 17] {
        let mut window: Value = serde_json::from_str(&fs::read_to_string(AFTER).unwrap()).unwrap();
        let end = &mut window["samples"][1];
        end["routeId"] = json!(format!("route-{}", "7".repeat(64)));
        let broker = end["brokers"][0]["broker"].clone();
        let count = 128 + omitted_probes;
        end["brokers"][0]["expected"] = json!(count);
        end["brokers"][0]["observed"] = json!(count);
        end["reads"]["commit"] = json!({"attempted":128,"succeeded":128});
        let rows = end["queues"].as_array_mut().unwrap();
        rows.splice(
            ..5,
            (0..count).map(|id| {
                let commit = if id < 128 { "0" } else { "unknown" };
                json!({"broker":broker, "queueId":id, "brokerOffset":"42", "commit":commit, "inflight":null})
            }),
        );
        end["failureCount"] = json!(omitted_probes);
        end["failures"] = (128..count)
            .take(16)
            .map(|id| json!({"broker":broker,"queueId":id,"stage":"commit","kind":"verification_limit"}))
            .collect();
        fs::write(&path, serde_json::to_vec(&window).unwrap()).unwrap();
        assert!(replay(&path, 70)["data"]["totalLag"].is_null());
        if omitted_probes == 17 {
            let end = &mut window["samples"][1];
            end["reads"]["commit"] = json!({"attempted":0,"succeeded":0});
            for row in &mut end["queues"].as_array_mut().unwrap()[..128] {
                row["commit"] = json!("1");
            }
            fs::write(&path, serde_json::to_vec(&window).unwrap()).unwrap();
            replay(&path, 64);
            // An interrupted round still queued all probes. The timeout
            // after the 17 limit details is itself outside the detail cap.
            let end = &mut window["samples"][1];
            end["failureCount"] = json!(18);
            end["elapsedNs"] = json!("8000000000");
            for row in &mut end["queues"].as_array_mut().unwrap()[..128] {
                row["commit"] = json!("unknown");
            }
            fs::write(&path, serde_json::to_vec(&window).unwrap()).unwrap();
            replay(&path, 70);
        }
    }
    fs::remove_file(path).unwrap();
}
