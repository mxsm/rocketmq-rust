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

use rocketmq_admin_core::core::broker::BrokerLogLevel::{Debug, Info};
use serde_json::{Value, json};

use super::*;
use crate::next::plan::{LogLevelAction, Undo};

const EXPIRES: u64 = 1_704_067_200_123;
const UTC: &str = "2024-01-01T00:00:00.123Z";

fn action() -> LogLevelAction {
    LogLevelAction {
        broker: "broker-a".into(),
        logger: "rocketmq_broker::processor".into(),
        current: Some(Info),
        level: Debug,
        ttl_seconds: 60,
        identity: "a".repeat(64),
    }
}

fn publish(log: &Log, outcome: Outcome, expiry: Option<u64>) -> Result<writer::Recorded<&'static str>, Error> {
    let file = log.file();
    let plan = RecordedPlan::log_level(&context(), action()).unwrap();
    with_local_runtime(runtime(), |service| async move {
        Annotation::default()
            .record_log_level(service.storage_io(), &file, plan, |_| async move {
                (outcome, expiry, "holder-marker,other=trace")
            })
            .await
    })
    .unwrap()
}

#[test]
fn only_a_validated_primary_logger_and_identity_can_enter_the_review() {
    let ctx = context();
    let original = RecordedPlan::log_level(&ctx, action()).unwrap();
    assert_eq!(original.log_level_action(), Some(&action()));
    assert_eq!(original.review.object, "broker/broker-a");
    assert_eq!(original.review.undo, Undo::Unavailable);
    assert!(original.request().is_none());
    assert_eq!(
        original.digest(),
        RecordedPlan::log_level(&ctx, action()).unwrap().digest()
    );
    for edit in [
        |a: &mut LogLevelAction| a.broker = "broker-b".into(),
        |a: &mut LogLevelAction| a.logger = "rocketmq_broker::processor::send".into(),
        |a: &mut LogLevelAction| a.level = Info,
        |a: &mut LogLevelAction| a.current = None,
        |a: &mut LogLevelAction| a.ttl_seconds = 900,
        |a: &mut LogLevelAction| a.identity = "b".repeat(64),
    ] {
        let mut changed = action();
        edit(&mut changed);
        assert_ne!(
            original.digest(),
            RecordedPlan::log_level(&ctx, changed).unwrap().digest()
        );
    }
    for edit in [
        |a: &mut LogLevelAction| a.broker = "broker-c".into(),
        |a: &mut LogLevelAction| a.broker = "broker-a:1".into(),
        |a: &mut LogLevelAction| a.logger = "rocketmq_broker::auth".into(),
        |a: &mut LogLevelAction| a.logger = "rocketmq_broker::processor,other=debug".into(),
        |a: &mut LogLevelAction| a.ttl_seconds = 59,
        |a: &mut LogLevelAction| a.ttl_seconds = 901,
        |a: &mut LogLevelAction| a.identity = "A".repeat(64),
        |a: &mut LogLevelAction| a.identity.truncate(63),
    ] {
        let mut invalid = action();
        edit(&mut invalid);
        assert!(RecordedPlan::log_level(&ctx, invalid).is_err());
    }
}

#[test]
fn verified_log_expiry_is_exact_offline_redacted_and_never_undoable() {
    let log = Log::new();
    let recorded = publish(&log, Outcome::Verified, Some(EXPIRES)).unwrap();
    assert!(recorded.saved);
    let storage = log.storage();
    let entry = Entry::read(&storage, &recorded.id).unwrap();
    let expiry = entry.log_level_expiry().unwrap();
    assert_eq!(expiry.timestamp_millis(), EXPIRES as i64);
    assert_eq!(entry.status_at(expiry - chrono::Duration::milliseconds(1)), "verified");
    assert_eq!(entry.status_at(expiry), "restored automatically");
    assert_eq!(
        entry.status_at(expiry + chrono::Duration::milliseconds(1)),
        "restored automatically"
    );
    let summary = serde_json::to_value(entry.summary("a")).unwrap();
    let (report, text) = view::detail(&entry, "op/a", None, None);
    assert_eq!(report.exit_code(false), 0);
    assert!(text.contains(UTC) && text.contains("restored automatically"));
    assert!(summary["fields"]["change"].as_str().unwrap().contains(UTC));
    let detail = serde_json::to_value(&report.rows[0]).unwrap();
    for fields in [&summary["fields"], &detail["fields"]] {
        assert_eq!(fields["action"], "set");
        assert_eq!(fields["object"], "broker/broker-a");
        assert_eq!(fields["logger"], action().logger);
        assert_eq!(fields["before"], "info");
        assert_eq!(fields["level"], "debug");
        assert_eq!(fields["ttl_seconds"], 60);
        assert_eq!(fields["expires_at_millis"], EXPIRES);
        assert_eq!(fields["expires_at"], UTC);
        assert_eq!(fields["result"], "restored automatically");
        assert_eq!(fields["undo"], "unavailable");
    }
    assert_eq!(detail["fields"]["state"], "restored automatically");
    let displayed = format!("{summary} {detail} {text}");
    for private in ["kind", "pins", "identity", &action().identity] {
        assert!(!displayed.contains(private));
    }
    let mut data = displayed;
    for kind in [Kind::Plan, Kind::Result] {
        data.push_str(&String::from_utf8(storage.read(&recorded.id, kind).unwrap().unwrap()).unwrap());
    }
    for private in [
        "127.0.0.1",
        "holder-marker",
        "other=trace",
        "operation_id",
        "secret",
        "access_key",
    ] {
        assert!(!data.contains(private));
    }
    assert!(matches!(
        for_undo(runtime(), log.file(), recorded.prefix),
        Err(QueryError::Usage(_))
    ));
}

#[test]
fn no_deadline_is_inferred_for_unverified_results_or_an_interrupted_intent() {
    let log = Log::new();
    for outcome in [
        Outcome::Unknown,
        Outcome::Failed,
        Outcome::Unchanged,
        Outcome::NotAttempted,
    ] {
        let id = publish(&log, outcome, None).unwrap().id;
        let entry = Entry::read(&log.storage(), &id).unwrap();
        assert_eq!(entry.status_at(DateTime::<Utc>::MAX_UTC), outcome.label());
        assert!(entry.log_level_expiry().is_none());
        let (report, text) = view::detail(&entry, "op/1", None, None);
        assert_eq!(
            report.exit_code(false),
            if outcome == Outcome::Unknown { 70 } else { 0 }
        );
        assert!(!text.contains("restored automatically"));
        assert!(!entry.summary("1").fields.contains_key("expires_at"));
        assert!(!report.rows[0].fields.contains_key("expires_at_millis"));
    }
    let file = log.file();
    let plan = RecordedPlan::log_level(&context(), action()).unwrap();
    let id = with_local_runtime(runtime(), |service| async move {
        let (send, receive) = tokio::sync::oneshot::channel();
        let annotation = Annotation::default();
        let write = annotation.record_log_level(service.storage_io(), &file, plan, |id| async move {
            send.send(id).unwrap();
            std::future::pending::<(Outcome, Option<u64>, ())>().await
        });
        tokio::select! {
            result = write => panic!("unexpected completion {result:?}"),
            id = receive => id.unwrap(),
        }
    })
    .unwrap();
    let entry = Entry::read(&log.storage(), &id).unwrap();
    assert_eq!(entry.status_at(DateTime::<Utc>::MAX_UTC), "result unknown");
    assert!(entry.intent.plan.request().is_none());
    assert!(for_undo(runtime(), log.file(), id).is_err());
    let (report, text) = view::detail(&entry, "op/1", None, None);
    assert_eq!(report.exit_code(false), 70);
    assert!(text.contains("No verified expiry"));
    assert!(!text.contains("restored automatically"));
}

#[test]
fn inconsistent_receipts_leave_only_the_intent_and_corrupt_files_are_rejected() {
    let log = Log::new();
    for (result, expiry) in [
        (Outcome::Verified, None),
        (Outcome::Verified, Some(0)),
        (Outcome::Verified, Some(u64::MAX)),
        (Outcome::Unknown, Some(EXPIRES)),
        (Outcome::Failed, Some(EXPIRES)),
    ] {
        assert_eq!(publish(&log, result, expiry), Err(Error::Incomplete));
    }
    let storage = log.storage();
    for id in storage.ids().unwrap() {
        assert_eq!(Entry::read(&storage, &id).unwrap().status(), "result unknown");
    }
    drop(storage);
    let id = publish(&log, Outcome::Verified, Some(EXPIRES)).unwrap().id;
    let storage = log.storage();
    let path = log.0.join("ops").join(format!("{id}.result.json"));
    let bytes = fs::read(&path).unwrap();
    for edit in [
        |r: &mut Value| r["log_level"]["expires_at_millis"] = json!(EXPIRES + 1),
        |r: &mut Value| r["log_level"]["expires_at_millis"] = Value::Null,
        |r: &mut Value| r["log_level"] = Value::Null,
        |r: &mut Value| r["brokers"]["broker-a"]["outcome"] = json!("failed"),
        |r: &mut Value| r["brokers"]["broker-a"]["version"] = json!(1),
        |r: &mut Value| r["log_level"]["operation_id"] = json!("unexpected"),
    ] {
        let mut corrupt: Value = serde_json::from_slice(&bytes).unwrap();
        edit(&mut corrupt);
        fs::write(&path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
        assert!(matches!(Entry::read(&storage, &id), Err(Error::Corrupt)));
    }
}
