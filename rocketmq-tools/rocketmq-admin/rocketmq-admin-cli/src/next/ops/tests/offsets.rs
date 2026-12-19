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

//! An interrupted rewind, an unknown reply and an acknowledged write
//! have different recovery rules even when the current offsets coincide.

use std::net::TcpListener;

use rocketmq_admin_core::core::supervised_mutation::{MutationFailureCode, OffsetResetPreviewRow};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::offset_plan::QueuePreview;

use super::*;
use crate::next::ops::offsets::{State, state, summarize};
use crate::next::plan::{OffsetAction, offset_identity, wire};

fn context() -> NamedContext {
    let [ns, a, b] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    wire::registered(
        &ns,
        &a.local_addr().unwrap().to_string(),
        &b.local_addr().unwrap().to_string(),
    )
}

fn action(queues: i32) -> OffsetAction {
    let rows = ["broker-a", "broker-b"]
        .into_iter()
        .flat_map(|broker| {
            (0..queues).map(move |id| {
                let delta = if id == 0 { 0 } else { -20 };
                OffsetResetPreviewRow {
                    broker_name: broker.into(),
                    queue_id: id,
                    current_offset: 100,
                    planned_offset: 100 + delta,
                    delta,
                    changed: delta != 0,
                }
            })
        })
        .collect();
    OffsetAction {
        group: "orders".into(),
        topic: "Orders".into(),
        requested: Some("2026-04-01T12:00:00.000Z".into()),
        source: None,
        comparison: "8".repeat(64),
        identity: "b".repeat(64),
        rows,
    }
}

fn reports(action: &OffsetAction) -> Vec<OffsetResetTargetReport> {
    action
        .rows
        .iter()
        .map(|row| OffsetResetTargetReport {
            broker_name: row.broker_name.clone(),
            queue_id: row.queue_id,
            expected_offset: row.current_offset,
            planned_offset: row.planned_offset,
            observed_offset: Some(row.planned_offset),
            applied: Some(row.changed),
            changed: row.changed,
            failure: None,
            retryable: false,
        })
        .collect()
}

fn publish(log: &Log, plan: RecordedPlan, rows: Vec<OffsetResetTargetReport>) -> Result<writer::Recorded<()>, Error> {
    let file = log.file();
    with_local_runtime(runtime(), |service| async move {
        Annotation::default()
            .record_offsets(service.storage_io(), &file, plan, |_| async move { (rows, ()) })
            .await
    })
    .unwrap()
}

#[test]
fn only_exact_pinned_queue_plans_are_recordable() {
    let ctx = context();
    let original = action(2);
    let saved = RecordedPlan::offsets(&ctx, original.clone()).unwrap();
    assert!(saved.matches(&ctx));
    assert_eq!(saved.offset_action(), Some(&original));
    assert!(saved.request().is_none());
    for change in [
        |a: &mut OffsetAction| a.rows[1].queue_id = 0,
        |a: &mut OffsetAction| a.rows[1].queue_id = 2,
        |a: &mut OffsetAction| a.rows.swap(0, 1),
        |a: &mut OffsetAction| a.rows[1].current_offset = -1,
        |a: &mut OffsetAction| a.rows[0].changed = true,
        |a: &mut OffsetAction| a.rows[0].broker_name = "other".into(),
        |a: &mut OffsetAction| a.identity = "x".repeat(64),
        |a: &mut OffsetAction| a.comparison.clear(),
        |a: &mut OffsetAction| a.requested = Some("invalid".into()),
        |a: &mut OffsetAction| a.source = Some("12345678".into()),
        |a: &mut OffsetAction| a.topic = "Orders\nextra".into(),
        |a: &mut OffsetAction| a.group = "orders/extra".into(),
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(RecordedPlan::offsets(&ctx, changed).is_err());
    }
    let mut restore = original;
    restore
        .rows
        .retain(|row| row.queue_id == 1 && row.broker_name == "broker-b");
    let row = &mut restore.rows[0];
    std::mem::swap(&mut row.current_offset, &mut row.planned_offset);
    row.delta = -row.delta;
    assert!(RecordedPlan::offsets(&ctx, restore.clone()).is_err());
    restore.requested = None;
    restore.source = Some("abc12345".into());
    let restored = RecordedPlan::offsets(&ctx, restore).unwrap();
    assert!(restored.valid());
    assert_ne!(saved.digest(), restored.digest());
}

#[test]
fn offset_cells_keep_decimals_beyond_exact_javascript_integers() {
    let log = Log::new();
    let mut change = action(2);
    let row = &mut change.rows[1];
    row.current_offset = 9_007_199_254_741_013;
    row.planned_offset = 9_007_199_254_740_993;
    let plan = RecordedPlan::offsets(&context(), change.clone()).unwrap();
    let record = publish(&log, plan, reports(&change)).unwrap();
    let entry = Entry::read(&log.storage(), &record.id).unwrap();
    let (report, _) = view::detail(&entry, "op/1", None, None);
    let json = serde_json::to_value(report.rows).unwrap();
    assert_eq!(json[1]["fields"]["before"], "9007199254741013");
    assert_eq!(json[1]["fields"]["target"], "9007199254740993");
    assert_eq!(json[1]["fields"]["observed"], "9007199254740993");
}

#[test]
fn receipt_distinguishes_lost_reply_from_unsent_even_if_the_target_is_observed() {
    let log = Log::new();
    let ctx = context();
    let change = action(3);
    let plan = RecordedPlan::offsets(&ctx, change.clone()).unwrap();
    let mut queues = reports(&change);
    queues[4].applied = None;
    queues[4].changed = false;
    queues[4].failure = Some(MutationFailureCode::Unavailable);
    queues[5].applied = Some(false);
    queues[5].observed_offset = None;
    let recorded = publish(&log, plan, queues.clone()).unwrap();
    assert!(recorded.saved);
    let data = fs::read_to_string(log.0.join("ops").join(format!("{}.result.json", recorded.id))).unwrap();
    assert!(data.contains(r#""applied":null"#));
    assert!(!data.contains("127.0.0.1"));
    let entry = Entry::read(&log.storage(), &recorded.id).unwrap();
    assert_eq!(entry.status(), "partial");
    let (report, text) = view::detail(&entry, "op/1", None, None);
    assert_eq!(report.exit_code(false), 70);
    assert!(text.contains("queue 1  100 -> 80  unknown  observed 80"));
    assert!(text.contains("queue 2  100 -> 80  not sent"));
    let json = serde_json::to_value(report.rows).unwrap();
    assert_eq!(json[1]["fields"]["applied"], true);
    assert!(json[4]["fields"]["applied"].is_null());
    assert_eq!(json[5]["fields"]["applied"], false);
    let (id, saved, brokers, stored) = for_undo(runtime(), log.file(), recorded.prefix).unwrap();
    assert_eq!(id, recorded.id);
    assert_eq!(saved.offset_action(), Some(&change));
    assert_eq!(stored, queues);
    assert!(brokers["broker-a"].outcome == Outcome::Verified);
    assert!(brokers["broker-b"].outcome == Outcome::Unknown);
}

#[test]
fn failed_verification_and_conflict_cannot_be_read_as_verified() {
    let change = action(2);
    let plan = RecordedPlan::offsets(&context(), change.clone()).unwrap();
    let mut rows = reports(&change);
    rows[3].observed_offset = Some(120);
    assert!(summarize(&plan, &rows).is_none());
    rows[3].failure = Some(MutationFailureCode::VerificationFailed);
    assert!(state(&rows[3]) == Some(State::Unverified));
    assert!(summarize(&plan, &rows).is_some());
    rows[3].applied = Some(false);
    rows[3].changed = false;
    rows[3].failure = Some(MutationFailureCode::Conflict);
    assert!(state(&rows[3]) == Some(State::Conflict));
    assert!(summarize(&plan, &rows).is_some());
    rows[1].applied = Some(false);
    rows[1].observed_offset = None;
    assert!(
        summarize(&plan, &rows).is_none(),
        "a conflict cannot follow an unsent queue"
    );
}

#[test]
fn incomplete_offset_receipt_preserves_unknown_intent_and_blocks_undo() {
    let log = Log::new();
    let change = action(2);
    let plan = RecordedPlan::offsets(&context(), change.clone()).unwrap();
    let mut rows = reports(&change);
    rows.pop();
    assert_eq!(publish(&log, plan, rows), Err(Error::Incomplete));
    let storage = log.storage();
    let id = storage.ids().unwrap().pop().unwrap();
    let entry = Entry::read(&storage, &id).unwrap();
    let (report, text) = view::detail(&entry, "op/1", None, None);
    assert_eq!(report.exit_code(false), 70);
    assert_eq!(text.matches("now UNKNOWN").count(), 4);
    assert!(for_undo(runtime(), log.file(), id.clone()).is_err());
    assert!(storage.read(&id, Kind::Result).unwrap().is_none());
}

#[test]
fn full_queue_limit_round_trips_and_receipt_tampering_is_rejected() {
    let log = Log::new();
    let change = action(500);
    let plan = RecordedPlan::offsets(&context(), change.clone()).unwrap();
    let id = publish(&log, plan, reports(&change)).unwrap().id;
    let storage = log.storage();
    let entry = Entry::read(&storage, &id).unwrap();
    assert_eq!(entry.status(), "verified");
    let mut receipt = entry.result.unwrap();
    assert_eq!(receipt.queues.len(), 1_000);
    receipt.queues.swap(1, 2);
    fs::write(
        log.0.join("ops").join(format!("{id}.result.json")),
        serde_json::to_vec(&receipt).unwrap(),
    )
    .unwrap();
    assert!(matches!(Entry::read(&storage, &id), Err(Error::Corrupt)));
}

#[test]
fn route_and_master_identity_survives_the_offset_change_but_not_a_broker_restart() {
    let route = "f".repeat(64);
    let mut a = QueuePreview {
        broker: "a".into(),
        queue_id: 0,
        master_fingerprint: Some("1".repeat(64)),
        conditional: None,
        source: "committed",
        pending_reset: Some(false),
        observed: Some(42),
        current: Some(42),
        minimum: Some(0),
        maximum: Some(100),
        minimum_timestamp_millis: None,
        raw_candidate: 10,
        effective: Some(10),
        delta: Some(-32),
        forward_blocked: false,
        action: "rewind",
        blocker: None,
    };
    let b = QueuePreview {
        broker: "b".into(),
        master_fingerprint: Some("2".repeat(64)),
        ..a.clone()
    };
    let id = offset_identity(&route, &[a.clone(), b.clone()]).unwrap();
    a.current = Some(10);
    assert_eq!(offset_identity(&route, &[b.clone(), a.clone()]).unwrap(), id);
    a.master_fingerprint = Some("3".repeat(64));
    assert_ne!(offset_identity(&route, &[a.clone(), b.clone()]).unwrap(), id);
    a.master_fingerprint = None;
    assert!(offset_identity(&route, &[a, b]).is_err());
}
