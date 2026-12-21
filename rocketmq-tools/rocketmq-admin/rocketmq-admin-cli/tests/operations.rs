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

//! Read the persisted v1 format through the installed command. Keep the
//! fixture independent of its production serializer and use only loopback.

#![cfg(unix)]

use std::cell::RefCell;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

struct Log(PathBuf);

impl Drop for Log {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn private(file: &Path, data: impl AsRef<[u8]>) {
    fs::write(file, data).unwrap();
    fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
}

fn hash(data: impl AsRef<[u8]>) -> String {
    use std::fmt::Write;
    let mut text = String::new();
    for byte in Sha256::digest(data) {
        write!(text, "{byte:02x}").unwrap();
    }
    text
}

impl Log {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("local-log-{}", uuid::Uuid::new_v4()));
        let dir = root.join("ops");
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        Self(root)
    }
    fn configure(&self, [ns, a, b]: &[String; 3]) {
        private(
            &self.0.join("contexts.toml"),
            format!(
                r#"[contexts.prod]
expected_cluster = "East"
nameserver = "{ns}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{a}", broker-b = "{b}" }}"#
            ),
        );
    }

    fn intent(&self, id: &str, [ns, a, b]: &[String; 3], age: i64) -> String {
        let row = json!({"fields":{"consume-enable":{"current":true,"target":false}},"blocked":null});
        let mut review = json!({"environment":"prod","cluster":"East","object":"group/orders","mode_topic":null,
            "brokers":{"broker-a":row,"broker-b":row},"unsupported_fields":false,"undo":"reversible"});
        review.sort_all_objects();
        let pins = hash(format!("\0prod\0East\0{ns}\0Orders\0broker-a\0{a}\0broker-b\0{b}\0"));
        let digest = hash(serde_json::to_vec(&review).unwrap());
        let data = serde_json::to_vec(&json!({"version":1,"id":id,
            "started":chrono::Utc::now()-chrono::Duration::days(age),"note":"patch broker-a",
            "plan":{"review":review,"digest":digest,"pins":pins,"versions":{"broker-a":6,"broker-b":1},
            "group_attribute_keys":{"broker-a":["region"]}}}))
        .unwrap();
        private(&self.0.join(format!("ops/{id}.plan.json")), &data);
        hash(data)
    }

    async fn run(&self, args: &[&str], code: i32) -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        cmd.kill_on_drop(true)
            .args(args)
            .arg("--context-file")
            .arg(self.0.join("contexts.toml"))
            .args(["--output", "json"])
            .env("ROCKETMQ_ADMIN_CONTEXT", "wrong")
            .env("NAMESRV_ADDR", "invalid")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE");
        if args[0] == "run" {
            cmd.env_remove("ROCKETMQ_ADMIN_CEILING");
        } else {
            cmd.env("ROCKETMQ_ADMIN_CEILING", "read");
        }
        let out = tokio::time::timeout(Duration::from_secs(15), cmd.output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out.status.code(), Some(code), "{args:?} {out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        for hidden in ["127.0.0.1", "sensitive-remote-detail", "local-log-", "private-marker"] {
            assert!(!text.contains(hidden));
        }
        let data: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(data["exitCode"], code);
        data
    }
}

fn ok(data: Value) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&data).unwrap())
}

fn broker(request: RemotingCommand, enabled: bool) -> RemotingCommand {
    match request.code() {
        339 => ok(
            json!({"generation":1,"autoCreateTopicEnable":true,"autoCreateSubscriptionGroup":true,
            "brokerPermission":6,"defaultTopicQueueNums":8,"messageIndexEnable":true,"traceTopicEnable":false}),
        ),
        352 => {
            assert_eq!(request.ext_field("group"), Some("orders"));
            let mut config = serde_json::to_value(SubscriptionGroupConfig::new("orders".into())).unwrap();
            config["consumeEnable"] = json!(enabled);
            config["attributes"] = json!({"region":"private-marker"});
            let mut reply = ok(config);
            reply.add_ext_field("subscriptionGroupVersion", "9");
            reply
        }
        _ => panic!("unexpected Broker RPC"),
    }
}

#[tokio::test]
async fn interrupted_reads_are_pinned_budgeted_and_never_manufacture_a_receipt() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pins = [&ns, &a, &b].map(|s| s.local_addr().unwrap().to_string());
    let log = Log::new();
    log.configure(&pins);
    log.intent("7e910abc", &pins, 0);
    let identity = |name: &str, endpoint: &str| json!({"cluster":"East","brokerName":name,"enableActingMaster":false,"brokerAddrs":{"0":endpoint}});
    let calls = RefCell::new(Vec::new());
    for allow in [false, true] {
        let mut args = vec!["get", "op/7", "--max-calls", "5"];
        if allow {
            args.push("--allow-unknown");
        }
        let result = tokio::select! {
            out=log.run(&args,if allow{0}else{70})=>out,
            _=loopback::serve(&ns,|req| {
                calls.borrow_mut().push(("ns",req.code()));
                ok(json!({"clusterAddrTable":{"East":["broker-a","broker-b"]},
                    "brokerAddrTable":{"broker-a":identity("broker-a",&pins[1]),"broker-b":identity("broker-b",&pins[2])}}))
            })=>unreachable!(),
            _=loopback::serve(&a,|req| {calls.borrow_mut().push(("a",req.code()));broker(req,false)})=>unreachable!(),
            _=loopback::serve(&b,|req| {calls.borrow_mut().push(("b",req.code()));broker(req,true)})=>unreachable!(),
        };
        assert_eq!(
            calls.take(),
            [("ns", 106), ("a", 339), ("a", 352), ("b", 339), ("b", 352)]
        );
        assert_eq!(result["status"], "partial");
        assert_eq!(result["scope"]["context"], "prod");
        let rows = &result["data"]["rows"];
        assert_eq!(rows[0]["fields"]["state"], "changed");
        assert_eq!(rows[0]["fields"]["now"], false);
        assert_eq!(rows[1]["fields"]["state"], "unchanged");
        assert_eq!(rows[1]["fields"]["now"], true);
        assert!(!log.0.join("ops/7e910abc.result.json").exists());
    }
    let mut moved = pins.clone();
    moved.swap(1, 2);
    tokio::select! {
        _=async {
            log.run(&["get","op/7","--max-calls","4"],64).await;
            log.configure(&moved);
            let result=log.run(&["get","op/7"],70).await;
            assert_eq!(result["data"]["rows"][0]["fields"]["state"],"unknown");
            assert_eq!(result["data"]["rows"][1]["fields"]["state"],"unknown");
        }=>{},
        _=ns.accept()=>panic!("an insufficient budget or changed pins allowed discovery"),
        _=a.accept()=>panic!("contacted moved master"),
        _=b.accept()=>panic!("contacted moved master"),
    }
}

#[tokio::test]
async fn filtered_prefixes_receipts_and_retention_stay_local_without_contexts() {
    let log = Log::new();
    let pins = ["not", "live", "today"].map(String::from);
    log.intent("7e910abc", &pins, 91);
    let checksum = log.intent("7e943200", &pins, 1);
    let success = json!({"outcome":"verified","version":3});
    private(
        &log.0.join("ops/7e943200.result.json"),
        serde_json::to_vec(&json!({
            "version":1,"id":"7e943200","intent_sha256":checksum,"finished":chrono::Utc::now(),
            "brokers":{"broker-a":success,"broker-b":success}
        }))
        .unwrap(),
    );
    let report = log
        .run(
            &[
                "ls",
                "ops",
                "--on",
                "prod:group/orders",
                "--where",
                "result = 'result unknown'",
            ],
            0,
        )
        .await;
    assert_eq!(report["status"], "local");
    assert_eq!(report["data"]["matched"], 1);
    assert_eq!(report["data"]["unmatched"], 1);
    assert_eq!(
        report["data"]["rows"][0]["fields"]["change"],
        "consume-enable=false on broker-a,broker-b"
    );
    assert_eq!(report["data"]["rows"][0]["address"], "op/7e91");
    assert_eq!(
        log.run(&["ls", "ops", "--on", "other:group/orders"], 0).await["data"]["matched"],
        0
    );
    log.run(&["get", "op/7e9"], 64).await;
    log.run(&["get", "op/xxx"], 64).await;
    log.run(&["get", "op/dead"], 66).await;
    let full = log.run(&["get", "op/7E943200"], 0).await;
    assert_eq!(full["data"]["rows"][0]["fields"]["state"], "verified");
    assert_eq!(full["data"]["rows"][0]["address"], "op/7e94");
    assert_eq!(log.run(&["run", "clean-ops"], 0).await["data"]["removed"], 1);
    assert_eq!(log.run(&["get", "op/7"], 0).await["data"]["rows"][0]["address"], "op/7");
    assert!(log.0.join("ops/7e943200.result.json").exists());
    private(&log.0.join("ops/7e943200.result.json"), "private-marker");
    log.run(&["get", "op/7"], 70).await;
    log.run(&["run", "clean-ops"], 70).await;
    assert!(log.0.join("ops/7e943200.plan.json").exists());
}
