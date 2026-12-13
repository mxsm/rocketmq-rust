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

use super::*;
use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::{
    OffsetPlanObservation, OffsetPlanProof,
};
use serde_json::json;

const MASTER: &str = "127.0.0.1:10911";
fn pins() -> DoctorRequest {
    DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "east".into(),
        "topic".into(),
        [("broker".into(), MASTER.into())].into(),
    )
    .unwrap()
}
fn discovery(count: u32) -> (ClusterInfo, TopicRouteData) {
    let broker = json!({"cluster":"east","brokerName":"broker","brokerAddrs":{"0":MASTER},"enableActingMaster":false});
    let info =
        serde_json::from_value(json!({"brokerAddrTable":{"broker":broker},"clusterAddrTable":{"east":["broker"]}}))
            .unwrap();
    let route=serde_json::from_value(json!({"brokerDatas":[broker],"queueDatas":[{"brokerName":"broker","readQueueNums":count,"writeQueueNums":count,"perm":6,"topicSysFlag":0}],"filterServerTable":{}})).unwrap();
    (info, route)
}

#[test]
fn limits_and_duplicate_owners_are_checked_before_queue_allocation() {
    let pins = pins();
    let (info, mut route) = discovery(1000);
    assert_eq!(layout(&pins, &info, route.clone()).unwrap().queues["broker"], 1000);
    route.broker_datas[0].set_enable_acting_master(true);
    assert!(matches!(
        layout(&pins, &info, route.clone()),
        Err(PlanError::RouteMismatch)
    ));
    route.broker_datas[0].set_enable_acting_master(false);
    route.queue_datas.push(route.queue_datas[0].clone());
    assert!(matches!(layout(&pins, &info, route), Err(PlanError::RouteMismatch)));
    for count in [1001, i32::MAX as u32] {
        let (_, route) = discovery(count);
        assert!(matches!(layout(&pins, &info, route), Err(PlanError::TargetLimit)));
    }
}

fn target() -> Target<'static> {
    Target {
        queue: MessageQueue::from_parts("topic", "broker", 0),
        count: 1,
        endpoint: MASTER,
    }
}

fn baseline(offset: Option<i64>, edit: impl FnOnce(&mut OffsetPlanProof)) -> Result<Baseline> {
    let mut proof = OffsetPlanProof {
        version: "v1".into(),
        source: "offset_table".into(),
        cluster: "east".into(),
        broker: "broker".into(),
        broker_id: 0,
        role: "ASYNC_MASTER".into(),
        instance: "abcdefab".repeat(4),
        group: "group".into(),
        topic: "topic".into(),
        queue_id: 0,
        read_queues: 1,
        pending: false,
        conditional: Some("338-v1".into()),
        minimum: Some(0),
        minimum_timestamp: None,
        maximum: Some(100),
    };
    edit(&mut proof);
    Baseline::verify(
        &pins(),
        "group",
        &target(),
        OffsetPlanObservation {
            offset,
            proof: Some(proof),
        },
    )
}
fn row(offset: Option<i64>, raw: i64, edit: impl Fn(&mut OffsetPlanProof)) -> QueuePreview {
    let read = || baseline(offset, &edit).unwrap();
    read().finish(read(), target().queue, raw, 1000).unwrap()
}

#[test]
fn rewind_scope_rejects_invalid_or_reserved_names_for_read_only_callers() {
    for topic in ["%RETRY%group", "%DLQ%group", "RMQ_SYS_TRACE_TOPIC", "invalid.topic"] {
        assert!(matches!(
            validate_rewind_scope("east", "group", topic),
            Err(PlanError::Invalid)
        ));
    }
    for group in ["%SYS%worker", "CID_DefaultHeartBeatSyncerTopic", "invalid.group"] {
        assert!(matches!(
            validate_rewind_scope("east", group, "topic"),
            Err(PlanError::Invalid)
        ));
    }
    assert!(validate_rewind_scope("east", "invoice-worker", "InvoiceIssued").is_ok());
}

#[test]
fn retained_minimum_rewind_needs_two_consistent_store_times_at_or_after_the_requested_instant() {
    for min in [0, 4] {
        for time in [None, Some(-1), Some(999)] {
            let result = row(Some(10), min, |p| {
                p.minimum = Some(min);
                p.minimum_timestamp = time;
            });
            assert_eq!(result.blocker, Some(Blocker::UnverifiedMinimum));
            assert!(result.effective.is_none() && result.minimum_timestamp_millis.is_none());
        }
        for millis in [1000, 1001] {
            let result = row(Some(10), min, |p| {
                p.minimum = Some(min);
                p.minimum_timestamp = Some(millis);
            });
            assert_eq!(result.effective, Some(min));
            assert_eq!(result.minimum_timestamp_millis, Some(millis));
        }
        // No move and non-boundary rewinds do not depend on this evidence.
        assert_eq!(row(Some(min), min, |p| p.minimum = Some(min)).action, "skip");
        assert_eq!(row(Some(10), min + 1, |p| p.minimum = Some(min)).action, "rewind");
    }
    let read = |min, time| {
        baseline(Some(10), |p| {
            p.minimum = Some(min);
            p.minimum_timestamp = time;
        })
        .unwrap()
    };
    for (before, after) in [
        (read(4, None), read(4, Some(1000))),
        (read(4, Some(1000)), read(4, None)),
        (read(4, Some(1000)), read(4, Some(1001))),
        (read(3, Some(1000)), read(4, Some(1000))),
        (read(4, Some(1000)), read(3, Some(1000))),
    ] {
        assert_eq!(
            before.finish(after, target().queue, 4, 1000).unwrap().blocker,
            Some(Blocker::UnverifiedMinimum)
        );
    }
}

#[test]
fn actual_zero_is_distinct_from_inferred_missing_pending_and_sentinel() {
    let zero = row(Some(0), 32, |_| {});
    assert_eq!((zero.current, zero.effective, zero.delta), (Some(0), Some(0), Some(0)));
    assert!(zero.forward_blocked);
    assert_eq!(zero.action, "skip");
    for (row, reason) in [
        (row(None, 0, |_| {}), Blocker::Uncommitted),
        (row(Some(-1), 0, |_| {}), Blocker::InvalidOffset),
        (row(Some(10), -1, |_| {}), Blocker::InvalidOffset),
        (row(Some(0), 0, |p| p.pending = true), Blocker::PendingReset),
        (row(Some(10), 0, |p| p.source = "minimum".into()), Blocker::MissingProof),
        (
            row(Some(10), 0, |p| p.conditional = None),
            Blocker::UnsupportedConditional,
        ),
        (row(Some(10), 0, |p| p.minimum = None), Blocker::MissingBounds),
        (row(Some(10), 0, |p| p.minimum = Some(1)), Blocker::OutsideRetention),
        (row(Some(10), 101, |_| {}), Blocker::OutsideRetention),
    ] {
        assert_eq!(row.blocker, Some(reason));
        assert!(row.effective.is_none() && row.delta.is_none());
    }
}

#[test]
fn rejects_wrong_primary_and_changes_between_reads() {
    for edit in [
        (|p: &mut OffsetPlanProof| p.broker_id = 1) as fn(&mut OffsetPlanProof),
        |p| p.role = "SLAVE".into(),
        |p| p.group = "other".into(),
        |p| p.read_queues = 2,
        |p| p.queue_id = 1,
        |p| p.cluster = "west".into(),
        |p| p.broker = "other".into(),
        |p| p.topic = "other".into(),
    ] {
        assert!(matches!(baseline(Some(4), edit), Err(PlanError::MasterMismatch)));
    }
    for after in [
        baseline(Some(5), |_| {}),
        baseline(Some(4), |p| p.pending = true),
        baseline(Some(4), |p| p.maximum = Some(99)),
        baseline(Some(4), |p| p.instance = "ba".repeat(16)),
    ] {
        assert!(matches!(
            baseline(Some(4), |_| {})
                .unwrap()
                .finish(after.unwrap(), target().queue, 1, 1000),
            Err(PlanError::Changed)
        ));
    }
}

#[test]
fn review_binds_the_generation_without_turning_normal_growth_into_drift() {
    let plan = |row| OffsetPreview {
        intent: OffsetResetPreviewRequest {
            cluster: "east".into(),
            topic: "topic".into(),
            consumer_group: "group".into(),
            timestamp: 1797040800000,
            force: false,
        },
        route: "a".repeat(64),
        rows: vec![row],
    };
    let initial = plan(row(Some(80), 70, |_| {}));
    let compare = initial.comparison_digest().unwrap();
    assert_eq!(
        compare,
        plan(row(Some(80), 70, |p| p.maximum = Some(101)))
            .comparison_digest()
            .unwrap()
    );
    assert_ne!(
        compare,
        plan(row(Some(80), 70, |p| p.instance = "1".repeat(32)))
            .comparison_digest()
            .unwrap()
    );
    assert_ne!(compare, plan(row(Some(81), 70, |_| {})).comparison_digest().unwrap());
    assert_ne!(compare, plan(row(Some(80), 71, |_| {})).comparison_digest().unwrap());
    let review = |preview: &OffsetPreview| {
        preview.review(
            "east-test",
            "2026-12-12T10:00:00+08:00",
            "2026-12-12T02:00:00.000Z",
            1000,
        )
    };
    assert!(review(&plan(row(None, 80, |_| {}))).is_err());
    let saved = review(&initial).unwrap();
    assert_eq!(saved.digest, review(&initial).unwrap().digest);
    let text = std::str::from_utf8(&saved.bytes).unwrap();
    assert!(!text.contains(MASTER) && !text.contains(&"abcdefab".repeat(4)));
    assert_eq!(saved.expires, 301000);
    assert_eq!(saved.id, &saved.digest[..12]);
    let end = text.find(",\"reviewId\":").unwrap();
    let payload = format!("{}}}", &text[..end]);
    let mut hash = String::new();
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    for b in Sha256::digest(payload.as_bytes()) {
        write!(&mut hash, "{b:02x}").unwrap();
    }
    assert_eq!(hash, saved.digest);
}
