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

use super::super::super::tests::CountingMutationAdmin;
use super::*;
use rocketmq_protocol::protocol::header::query_consumer_offset_response_header::{
    OffsetPlanObservation, OffsetPlanProof,
};
use std::sync::atomic::Ordering;

const ADDRESS: &str = "192.0.2.1:10911";

fn restore() -> OffsetRestoreRequest {
    OffsetRestoreRequest {
        cluster: "cluster-a".into(),
        topic: "orders".into(),
        consumer_group: "order-worker".into(),
        targets: vec![OffsetRestoreTarget {
            broker_name: "broker-a".into(),
            queue_id: 2,
            expected_offset: 11_200,
            target_offset: 11_800,
        }],
    }
}

fn layout() -> BTreeMap<String, Master> {
    BTreeMap::from([(
        "broker-a".into(),
        Master {
            address: ADDRESS.into(),
            read_queues: 4,
        },
    )])
}

fn position(offset: i64, maximum: i64) -> QueuePreview {
    let proof = OffsetPlanProof {
        version: "v1".into(),
        cluster: "cluster-a".into(),
        broker: "broker-a".into(),
        broker_id: 0,
        role: "ASYNC_MASTER".into(),
        instance: "a".repeat(32),
        group: "order-worker".into(),
        topic: "orders".into(),
        queue_id: 2,
        read_queues: 4,
        source: "offset_table".into(),
        pending: true,
        conditional: Some("338-v1".into()),
        minimum: Some(0),
        maximum: Some(maximum),
        minimum_timestamp: None,
    };
    verify_offset_position(
        "cluster-a",
        ADDRESS,
        "order-worker",
        MessageQueue::from_parts("orders", "broker-a", 2),
        4,
        OffsetPlanObservation {
            offset: Some(offset),
            proof: Some(proof),
        },
    )
    .unwrap()
}

#[test]
fn restore_requires_exact_nonnegative_targets_within_the_current_route() {
    let mut request = restore();
    assert!(validate_restore(&request).is_ok());
    request.targets[0].target_offset = -1;
    assert!(validate_restore(&request).is_err());
    request.targets[0].target_offset = 20;
    request.targets[0].expected_offset = -1;
    assert!(validate_restore(&request).is_err());
    request.targets[0].expected_offset = 10;
    request.targets[0].queue_id = 4;
    assert!(resolve_restore(&request, Arc::new(MutationPlanSeal), &layout()).is_err());
    request.targets[0].queue_id = 3;
    request.targets.push(request.targets[0].clone());
    assert!(validate_restore(&request).is_err());
    request.targets.clear();
    assert!(validate_restore(&request).is_err());
    request.targets = vec![restore().targets.remove(0); MAX_OFFSET_RESET_TARGETS + 1];
    assert!(validate_restore(&request).is_err());
}

#[test]
fn restore_refuses_drift_and_unretained_targets_even_if_a_reset_is_pending() {
    let mut plan = resolve_restore(&restore(), Arc::new(MutationPlanSeal), &layout()).unwrap();
    let target = &plan.targets[0];
    assert!(check_restore(&mut plan.masters, target, 4, position(11_220, 12_000)).is_err());
    assert!(check_restore(&mut plan.masters, target, 4, position(11_200, 11_799)).is_err());
    assert!(plan.masters.is_empty());
}

#[tokio::test]
async fn partial_restore_binds_the_full_layout_and_matching_generation_to_its_own_session() {
    let seal = Arc::new(MutationPlanSeal);
    let mut plan = resolve_restore(&restore(), seal.clone(), &layout()).unwrap();
    let value = position(11_200, 11_800);
    let fingerprint = value.master_fingerprint.clone().unwrap();
    assert_eq!(value.pending_reset, Some(true));
    assert!(value.blocker.is_none());
    assert_eq!(plan.rows()[0].delta, 600);
    check_restore(&mut plan.masters, &plan.targets[0], 4, value).unwrap();
    assert!(require_bound(&seal, &plan).is_err());
    assert!(!plan.bind_master("broker-a", ADDRESS, 1, &fingerprint));
    assert!(!plan.bind_master("broker-a", ADDRESS, 4, &"b".repeat(64)));
    assert!(!plan.bind_master("broker-a", "192.0.2.2:10911", 4, &fingerprint));
    assert!(plan.bind_master("broker-a", ADDRESS, 4, &fingerprint));
    assert!(require_bound(&seal, &plan).is_ok());
    assert!(require_bound(&Arc::new(MutationPlanSeal), &plan).is_err());
    assert!(!plan.bind_master("broker-a", "192.0.2.2:10911", 4, &fingerprint));
    assert!(require_bound(&seal, &plan).is_err());
    let fake = CountingMutationAdmin::new(4);
    assert!(execute_offset_reset_checked(&fake, &seal, &plan).await.is_err());
}

#[tokio::test]
async fn a_failed_broker_blocks_the_entire_review_even_when_every_returned_row_is_bound() {
    let seal = Arc::new(MutationPlanSeal);
    let mut targets = resolve_restore(&restore(), seal.clone(), &layout()).unwrap().targets;
    targets[0].row.queue_id = 0;
    let mut plan = OffsetResetPlan::try_new(
        seal.clone(),
        "cluster-a".into(),
        "orders".into(),
        "order-worker".into(),
        OffsetSelection::PinnedRewind { timestamp: 1 },
        targets,
        vec![MutationTargetFailure {
            broker_name: "broker-b".into(),
            queue_id: None,
            code: MutationFailureCode::Unavailable,
            retryable: true,
        }],
    )
    .unwrap();
    assert!(plan.bind_master("broker-a", ADDRESS, 1, &"c".repeat(64)));
    assert!(require_bound(&seal, &plan).is_err());
    let fake = CountingMutationAdmin::new(1);
    assert!(execute_offset_reset_checked(&fake, &seal, &plan).await.is_err());
}

fn rewind() -> OffsetResetPreviewRequest {
    OffsetResetPreviewRequest {
        cluster: "cluster-a".into(),
        topic: "orders".into(),
        consumer_group: "order-worker".into(),
        timestamp: 1,
        force: false,
    }
}

fn pins(masters: &[(&str, &str)]) -> DoctorRequest {
    DoctorRequest::try_new(
        "192.0.2.1:9876".into(),
        "cluster-a".into(),
        "health".into(),
        masters
            .iter()
            .map(|&(name, address)| (name.into(), address.into()))
            .collect(),
    )
    .unwrap()
}

async fn assert_refused(
    fake: &CountingMutationAdmin,
    request: &OffsetResetPreviewRequest,
    pins: &DoctorRequest,
    counts: &BTreeMap<String, u32>,
) {
    let error = preview_pinned_reset(fake, Arc::new(MutationPlanSeal), request, pins, counts)
        .await
        .unwrap_err();
    let diagnostic = format!("{error:?} {error}");
    assert!(!diagnostic.contains("10.0.0.") && !diagnostic.contains("192.0.2."));
    assert_eq!(fake.preview_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn changed_discovery_even_on_the_last_broker_stops_before_the_first_stats_read() {
    let first = ("broker-0", "10.0.0.1:10911");
    let second = ("broker-1", "10.0.0.2:10911");
    let reviewed = pins(&[first, second]);
    let counts = BTreeMap::from([("broker-0".to_owned(), 1), ("broker-1".to_owned(), 2)]);
    let request = rewind();
    let mut fake = CountingMutationAdmin::with_queue_counts(&[1, 2]);
    let moved = pins(&[first, ("broker-1", "192.0.2.10:10911")]);
    assert_refused(&fake, &request, &moved, &counts).await;
    let renamed = pins(&[first, ("another", second.1)]);
    let renamed_counts = BTreeMap::from([("broker-0".to_owned(), 1), ("another".to_owned(), 2)]);
    assert_refused(&fake, &request, &renamed, &renamed_counts).await;
    assert_refused(
        &fake,
        &request,
        &pins(&[first]),
        &BTreeMap::from([("broker-0".into(), 1)]),
    )
    .await;
    let increased = CountingMutationAdmin::with_queue_counts(&[1, 20]);
    assert_refused(&increased, &request, &reviewed, &counts).await;
    let redistributed = CountingMutationAdmin::with_queue_counts(&[2, 1]);
    assert_refused(&redistributed, &request, &reviewed, &counts).await;
    fake.route.broker_datas[1]
        .broker_addrs_mut()
        .insert(MASTER_ID, "192.0.2.9:10911".into());
    assert_refused(&fake, &request, &reviewed, &counts).await;
}

#[tokio::test]
async fn pinned_reset_requires_exact_request_scope_and_a_complete_reviewed_budget() {
    let fake = CountingMutationAdmin::new(2);
    let pins = pins(&[("broker-0", "10.0.0.1:10911")]);
    let counts = BTreeMap::from([("broker-0".to_owned(), 2)]);
    assert_refused(&fake, &rewind(), &pins, &BTreeMap::new()).await;
    assert_refused(
        &fake,
        &OffsetResetPreviewRequest {
            cluster: "cluster-b".into(),
            ..rewind()
        },
        &pins,
        &counts,
    )
    .await;
    assert_refused(
        &fake,
        &OffsetResetPreviewRequest {
            force: true,
            ..rewind()
        },
        &pins,
        &counts,
    )
    .await;
    let seal = Arc::new(MutationPlanSeal);
    let result = preview_pinned_reset(&fake, seal.clone(), &rewind(), &pins, &counts)
        .await
        .unwrap();
    assert_eq!(fake.preview_calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.target_count(), 2);
    assert!(result.matches_master("broker-0", "10.0.0.1:10911"));
    assert!(execute_offset_reset_checked(&fake, &seal, &result).await.is_err());
    assert_eq!(fake.reset_calls.load(Ordering::SeqCst), 0);
}
