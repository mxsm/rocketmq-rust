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

fn observation(offset: Option<i64>, edit: impl FnOnce(&mut OffsetPlanProof)) -> OffsetPlanObservation {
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
    OffsetPlanObservation {
        offset,
        proof: Some(proof),
    }
}

fn baseline(offset: Option<i64>, edit: impl FnOnce(&mut OffsetPlanProof)) -> Result<Baseline> {
    Baseline::verify("east", "group", &target(), observation(offset, edit))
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

fn plan(row: QueuePreview) -> OffsetPreview {
    OffsetPreview {
        intent: OffsetResetPreviewRequest {
            cluster: "east".into(),
            topic: "topic".into(),
            consumer_group: "group".into(),
            timestamp: 1797040800000,
            force: false,
        },
        route: "a".repeat(64),
        rows: vec![row],
    }
}

#[test]
fn review_binds_the_generation_without_turning_normal_growth_into_drift() {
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

#[test]
fn exact_queue_read_budget_includes_discovery_and_final_route_check() {
    assert_eq!(check_budget(0, 3), Err(PlanError::Budget { required: 4 }));
    assert_eq!(check_budget(2, 9), Err(PlanError::Budget { required: 10 }));
    assert_eq!(check_budget(2, 10), Ok(()));
}

#[test]
fn pending_resets_must_agree_with_the_position_visible_to_consumers() {
    let pending = || baseline(Some(4), |p| p.pending = true).unwrap();
    assert_eq!(pending().pending_commit(), Some(4));
    assert_eq!(baseline(Some(4), |_| {}).unwrap().pending_commit(), None);
    let unsupported = baseline(Some(4), |p| {
        p.pending = true;
        p.conditional = None;
    })
    .unwrap();
    assert_eq!(unsupported.pending_commit(), None);
    for visible in [Some(3), Some(5), None] {
        assert!(matches!(
            pending().position(pending(), target().queue, visible),
            Err(PlanError::Changed)
        ));
    }
    assert!(pending().position(pending(), target().queue, Some(4)).is_ok());
}

#[test]
fn positions_read_real_pending_commits_and_bind_them_to_the_master_and_route() {
    let positions = |offset, edit: fn(&mut OffsetPlanProof)| {
        let sample = || baseline(offset, edit).unwrap();
        OffsetPositions {
            scope: validate_rewind_scope("east", "group", "topic").unwrap(),
            route: "a".repeat(64),
            rows: vec![sample()
                .position(sample(), target().queue, sample().pending_commit())
                .unwrap()],
        }
    };
    let first = positions(Some(4), |p| p.pending = true);
    let entry = &first.rows()[0];
    assert_eq!(entry.current, Some(4));
    assert_eq!(entry.pending_reset, Some(true));
    assert_eq!(entry.blocker, None);
    let id = first.comparison_digest().unwrap();
    assert_eq!(
        id,
        positions(Some(4), |p| {
            p.pending = true;
            p.maximum = Some(101);
        })
        .comparison_digest()
        .unwrap()
    );
    assert_ne!(id, positions(Some(4), |_| {}).comparison_digest().unwrap());
    assert_ne!(
        id,
        positions(Some(5), |p| p.pending = true).comparison_digest().unwrap()
    );
    assert_ne!(
        id,
        positions(Some(4), |p| {
            p.pending = true;
            p.instance = "1".repeat(32);
        })
        .comparison_digest()
        .unwrap()
    );
    let mut moved = first;
    moved.route = "b".repeat(64);
    assert_ne!(id, moved.comparison_digest().unwrap());
    for blocked in [
        positions(None, |p| p.pending = true),
        positions(Some(4), |p| p.conditional = None),
        positions(Some(4), |p| p.source = "minimum".into()),
        positions(Some(4), |p| p.minimum = Some(5)),
    ] {
        assert!(!blocked.eligible());
        assert_eq!(blocked.comparison_digest(), Err(PlanError::Invalid));
    }
    let pending = baseline(Some(4), |p| p.pending = true).unwrap();
    let cleared = baseline(Some(4), |_| {}).unwrap();
    assert!(matches!(
        pending.position(cleared, target().queue, Some(4)),
        Err(PlanError::Changed)
    ));
    assert_eq!(
        row(Some(4), 1, |p| p.pending = true).blocker,
        Some(Blocker::PendingReset)
    );
}

#[cfg(feature = "client-adapter")]
#[test]
fn exact_verification_still_requires_the_expected_queue_owner_and_real_bounds() {
    let project = |proof, count| verify_offset_position("east", MASTER, "group", target().queue, count, proof);
    let success = project(observation(Some(0), |p| p.pending = true), 1).unwrap();
    assert_eq!(success.current, Some(0));
    assert_eq!(success.blocker, None);
    assert!(matches!(
        project(observation(Some(0), |_| {}), 0),
        Err(PlanError::Invalid)
    ));
    assert!(matches!(
        project(observation(Some(0), |p| p.group = "other".into()), 1),
        Err(PlanError::MasterMismatch)
    ));
    let unverified = project(
        OffsetPlanObservation {
            offset: Some(0),
            proof: None,
        },
        1,
    )
    .unwrap();
    assert_eq!(unverified.current, None);
    assert_eq!(unverified.blocker, Some(Blocker::MissingProof));
    let out_of_range = project(observation(Some(101), |_| {}), 1).unwrap();
    assert_eq!(out_of_range.blocker, Some(Blocker::OutsideRetention));
}

#[cfg(feature = "named-context")]
#[test]
fn review_admission_checks_freshness_identity_and_every_queue_before_dispatch() {
    use crate::diagnostics::OffsetPlan;
    const TIME: &str = "2026-12-12T10:00:00+08:00";
    let task = OffsetPlan::try_new("east", "group", "topic", TIME).unwrap();
    let original = plan(row(Some(80), 70, |_| {}));
    let display = task.output(&original);
    assert!(display.eligible);
    assert_eq!(display.impact_offsets.as_deref(), Some("10"));
    assert_eq!(task.request(), &original.intent);
    let saved = original.review("lab", TIME, &display.utc, 1_000).unwrap();
    let check = |preview: &OffsetPreview, now| task.verify_review(preview, "lab", &saved.bytes, now);
    assert_eq!(check(&original, 1_000).unwrap(), saved.expires);
    let grown = plan(row(Some(80), 70, |p| p.maximum = Some(150)));
    assert_eq!(check(&grown, saved.expires - 1).unwrap(), saved.expires);
    assert!(check(&original, 999).is_err());
    assert!(check(&original, saved.expires).is_err());
    assert!(task.verify_review(&original, "other", &saved.bytes, 1_000).is_err());
    for changed in [
        plan(row(Some(100), 70, |_| {})),
        plan(row(Some(80), 69, |_| {})),
        plan(row(Some(80), 70, |p| p.maximum = Some(99))),
        plan(row(Some(80), 70, |p| p.instance = "1".repeat(32))),
        plan(row(Some(80), 70, |p| p.pending = true)),
    ] {
        assert!(check(&changed, 1_200).is_err());
    }
    let mut moved = original;
    moved.route = "b".repeat(64);
    assert!(check(&moved, 1_200).is_err());
    moved.intent.topic = "other".into();
    let replacement = moved.review("lab", TIME, &display.utc, 1_000).unwrap();
    assert!(task.verify_review(&moved, "lab", &replacement.bytes, 1_200).is_err());
    assert!(!task.output(&moved).eligible);
}

#[cfg(feature = "named-context")]
#[test]
fn reviews_require_canonical_bytes_even_when_the_supplied_digest_is_consistent() {
    use crate::diagnostics::OffsetPlan;
    const TIME: &str = "2026-12-12T02:00:00.000Z";
    let task = OffsetPlan::try_new("east", "group", "topic", TIME).unwrap();
    let preview = || plan(row(Some(80), 90, |_| {}));
    let live = preview();
    let save = |evidence: &OffsetPreview| evidence.review("lab", TIME, TIME, 1_000).unwrap();
    let saved = save(&live);
    let check = |bytes: &[u8]| task.verify_review(&live, "lab", bytes, 1_001);
    assert!(check(&saved.bytes).is_ok());
    let canonical = std::str::from_utf8(&saved.bytes).unwrap();
    for bad in [
        canonical.replace(&saved.id, "short"),
        canonical.replace(&saved.digest, "wrong"),
        canonical.trim_end().to_owned(),
        canonical.replacen('{', "{\"extra\":false,", 1),
        canonical.replacen('{', "{\"topic\":\"topic\",", 1),
        canonical.replacen('{', "{\"issuedAtMillis\":\"1000\",", 1),
        " ".repeat(OffsetPlan::MAX_REVIEW_BYTES + 1),
    ] {
        assert!(check(bad.as_bytes()).is_err());
    }
    let mut altered = preview();
    altered.rows[0].action = "rewind";
    assert_eq!(altered.comparison_digest(), live.comparison_digest());
    assert!(check(&save(&altered).bytes).is_err());
    let mut impossible = preview();
    impossible.rows[0].maximum = Some(89);
    assert!(check(&save(&impossible).bytes).is_err());
}
