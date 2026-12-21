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

use std::cell::Cell;
use std::fs;
use std::net::TcpListener;

use clap::Parser;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_runtime::RuntimeConfig;

use super::*;
use crate::next::plan::wire::{operation_plan, registered};
use crate::rocketmq_cli::with_local_runtime;
use writer::Annotation;

mod log_level;
mod offsets;

struct Log(PathBuf);

impl Log {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("oplog-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn file(&self) -> PathBuf {
        self.0.join("contexts.toml")
    }

    fn storage(&self) -> Storage {
        Storage::open(&self.file(), Access::Inspect).unwrap()
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[derive(Parser)]
struct Writer {
    #[command(flatten)]
    annotation: Annotation,
}

fn runtime() -> RuntimeConfig {
    RuntimeConfig {
        worker_threads: 1,
        ..RuntimeConfig::server_default("operations-test")
    }
}

fn context() -> NamedContext {
    let [ns, a, b] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    registered(
        &ns,
        &a.local_addr().unwrap().to_string(),
        &b.local_addr().unwrap().to_string(),
    )
}

fn results() -> Results {
    BTreeMap::from([
        (
            "broker-a".into(),
            BrokerResult {
                outcome: Outcome::Verified,
                version: Some(3),
            },
        ),
        (
            "broker-b".into(),
            BrokerResult {
                outcome: Outcome::NotAttempted,
                version: None,
            },
        ),
    ])
}

#[test]
fn prefix_is_shortest_unique_across_filtered_and_unfiltered_views() {
    let ids = ["0ab0ce01", "0ab0ce02", "0abc1234", "af000000"].map(String::from);
    for (i, short) in ["0ab0ce01", "0ab0ce02", "0abc", "a"].iter().enumerate() {
        assert_eq!(prefix(&ids, i), *short);
        assert_eq!(resolve(&ids, &short.to_uppercase()), Ok(i));
        assert_eq!(resolve(&ids, &ids[i]), Ok(i));
    }
    assert_eq!(resolve(&ids, "0ab0"), Err(Error::Ambiguous));
    assert_eq!(resolve(&ids, "01"), Err(Error::Missing));
    for bad in ["", "abz", "../d", "0ab0ce012"] {
        assert_eq!(resolve(&ids, bad), Err(Error::InvalidId));
    }
}

#[test]
fn annotation_is_a_bounded_label_and_not_a_payload_channel() {
    for note in ["patch broker-b", "工单 112", "CHG-4031"] {
        assert!(Writer::try_parse_from(["writer", "--note", note]).is_ok());
    }
    for note in [
        "",
        "body private-body",
        "access_key marker",
        "P_W-D marker",
        "Tls marker",
        "SSL marker",
        "pass-phrase marker",
        "secretKey test",
        "ACL pass",
        "pAssWorD marker",
        "reset\nvalues",
        "user=abc",
        "{\"message\":1}",
        "消息正文",
        "凭据",
        "https://example.com",
        "\u{1b}[2J",
        &"x".repeat(161),
    ] {
        assert!(Writer::try_parse_from(["writer", "--note", note]).is_err());
    }
}

#[test]
fn a_failed_intent_prevents_the_effect() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    fs::write(log.0.join("ops"), b"occupied").unwrap();
    let ran = &Cell::new(false);
    let file = log.file();
    let result = with_local_runtime(runtime(), |service| async move {
        Annotation::default()
            .record(service.storage_io(), &file, &plan, |_| async {
                ran.set(true);
                (results(), ())
            })
            .await
    })
    .unwrap();
    assert_eq!(result, Err(Error::Storage));
    assert!(!ran.get());
}

#[test]
fn receipts_are_bound_to_the_exact_safe_intent_including_partial_outcomes() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    let annotation = Writer::try_parse_from(["writer", "--note", "patch broker-b"])
        .unwrap()
        .annotation;
    let pending_file = log.file();
    let file = log.file();
    let recorded = with_local_runtime(runtime(), |service| async move {
        let lane = service.storage_io();
        annotation
            .record(lane, &file, &plan, |id| async move {
                let pending = lane
                    .spawn_io("test-read-intent", move || {
                        assert!(clean(&pending_file, Utc::now()).is_err());
                        Entry::read(&Storage::open(&pending_file, Access::Inspect)?, &id)
                    })
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pending.status(), "result unknown");
                (results(), "never-persist-this-response")
            })
            .await
    })
    .unwrap()
    .unwrap();
    assert!(recorded.saved);
    let id = recorded.id;
    assert!(id.starts_with(&recorded.prefix));
    assert_eq!(recorded.output, "never-persist-this-response");
    let storage = log.storage();
    let entry = Entry::read(&storage, &id).unwrap();
    assert_eq!(id.len(), 8);
    assert_eq!(entry.status(), "partial");
    assert_eq!(entry.intent.plan.group_attribute_keys["broker-a"], ["owner"]);
    assert_eq!(entry.intent.plan.versions["broker-a"], 2);
    assert_eq!(entry.result.as_ref().unwrap().brokers["broker-a"].version, Some(3));
    let (report, text) = view::detail(&entry, "op/1", None, None);
    assert_eq!(report.exit_code(false), 0);
    assert!(text.contains("broker-a  verified") && text.contains("broker-b  not attempted"));
    assert!(text.contains("patch broker-b"));
    for file in fs::read_dir(log.0.join("ops")).unwrap() {
        let data = fs::read_to_string(file.unwrap().path()).unwrap();
        for secret in ["127.0.0.1", "-marker", "acl.secret", "never-persist-this-response"] {
            assert!(!data.contains(secret));
        }
    }
    let mut corrupt = entry.intent;
    corrupt.note = Some("changed".into());
    fs::write(
        log.0.join("ops").join(format!("{id}.plan.json")),
        serde_json::to_vec(&corrupt).unwrap(),
    )
    .unwrap();
    assert!(matches!(Entry::read(&storage, &id), Err(Error::Corrupt)));
}

#[test]
fn interrupted_operation_is_compared_per_broker_without_inventing_a_result() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    let file = log.file();
    let id = with_local_runtime(runtime(), |service| async move {
        let (send, receive) = tokio::sync::oneshot::channel();
        let note = Annotation::default();
        let action = note.record(service.storage_io(), &file, &plan, |id| async move {
            send.send(id).unwrap();
            std::future::pending::<(Results, ())>().await
        });
        tokio::select! {
            result = action => panic!("unexpected completion {result:?}"),
            id = receive => id.unwrap(),
        }
    })
    .unwrap();
    let storage = log.storage();
    let entry = Entry::read(&storage, &id).unwrap();
    assert_eq!(entry.status(), "result unknown");
    let observed = operation_plan(false, true);
    let (report, text) = view::detail(&entry, "op/9", Some(&observed), None);
    assert_eq!(report.exit_code(false), 70);
    assert_eq!(report.exit_code(true), 0);
    assert!(
        text.contains("broker-a  changed") && text.contains("broker-b  unchanged"),
        "{text}"
    );
    let (_, text) = view::detail(&entry, "op/9", None, None);
    assert_eq!(text.matches("now UNKNOWN").count(), 2);
    assert!(storage.read(&id, Kind::Result).unwrap().is_none());
}

#[test]
fn a_failed_receipt_keeps_the_full_operation_id_and_observed_outcomes() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    let file = log.file();
    let ops = log.0.join("ops");
    let result = with_local_runtime(runtime(), |service| async move {
        let lane = service.storage_io();
        Annotation::default()
            .record(lane, &file, &plan, |id| async move {
                let observed = id.clone();
                // Simulate an independent publication racing the receipt.
                lane.spawn_io("test-colliding-receipt", move || {
                    fs::create_dir(ops.join(format!("{id}.result.json"))).unwrap();
                })
                .await
                .unwrap();
                (results(), observed)
            })
            .await
    })
    .unwrap()
    .unwrap();
    assert!(!result.saved);
    assert_eq!(result.output, result.id);
    assert_eq!(result.prefix, result.id);
    let storage = log.storage();
    assert!(storage.read(&result.id, Kind::Plan).unwrap().is_some());
}

#[test]
fn an_incomplete_receipt_cannot_turn_an_attempt_into_a_success() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    let file = log.file();
    let result = with_local_runtime(runtime(), |service| async move {
        Annotation::default()
            .record(service.storage_io(), &file, &plan, |_| async {
                let mut rows = results();
                rows.remove("broker-b");
                (rows, ())
            })
            .await
    })
    .unwrap();
    assert_eq!(result, Err(Error::Incomplete));
    let storage = log.storage();
    let ids = storage.ids().unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(Entry::read(&storage, &ids[0]).unwrap().status(), "result unknown");
}

#[test]
fn collision_retries_and_only_manual_cleanup_expires_validated_operations() {
    let log = Log::new();
    let plan = operation_plan(true, true);
    let storage = Storage::open(&log.file(), Access::Record).unwrap();
    let cutoff = Utc::now() - chrono::Duration::days(90);
    let mut intent = Intent {
        version: 1,
        id: String::new(),
        started: cutoff,
        note: None,
        plan: RecordedPlan::capture(&plan).unwrap(),
    };
    let hash = writer::begin(&storage, &mut intent, || 0xdeadbeef).unwrap();
    let receipt = Receipt {
        version: 1,
        id: intent.id.clone(),
        intent_sha256: hash,
        finished: cutoff,
        brokers: results(),
        queues: Vec::new(),
        log_level: None,
    };
    let bytes = serde_json::to_vec(&receipt).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("log_level"));
    storage.publish(&intent.id, Kind::Result, &bytes).unwrap();
    let mut random = [0xdeadbeef, 0xfedcba09].into_iter();
    intent.started -= chrono::Duration::seconds(1);
    writer::begin(&storage, &mut intent, || random.next().unwrap()).unwrap();
    assert_eq!(intent.id, "fedcba09");
    assert_eq!(Entry::read(&storage, "deadbeef").unwrap().status(), "partial");
    assert_eq!(storage.ids().unwrap().len(), 2);
    assert!(clean(&log.file(), cutoff).is_err());
    drop(storage);
    assert_eq!(clean(&log.file(), cutoff), Ok(1));
    assert_eq!(log.storage().ids().unwrap(), ["deadbeef"]);
    assert_eq!(clean(&log.file(), Utc::now()), Ok(1));
    let storage = log.storage();
    assert!(storage.ids().unwrap().is_empty());
    assert!(storage.read("deadbeef", Kind::Result).unwrap().is_none());
}
