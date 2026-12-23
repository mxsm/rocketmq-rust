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
use rocketmq_protocol::message::frame::FrameView;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;

use crate::processor::pop_lite_message_processor::response::compose_pop_lite_response;
use crate::processor::pop_lite_message_processor::response::PopLiteResponseKind;
use crate::processor::pop_lite_message_processor::PopLiteVisibilityUpdate;

#[tokio::test]
async fn pop_lite_resume_core_real_store_causality_advances_offset_once() {
    let mut runtime = new_lite_test_runtime("pop-lite-core-consume").await;
    seed_lite_query_state(&mut runtime);
    seed_lmq_message(&mut runtime, "child-a", b"lite-body").await;
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    runtime.composition.state.lite_event_dispatcher().do_full_dispatch(
        &client_id,
        &group,
        &HashSet::from([lmq_name.clone()]),
    );

    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    let batch = runtime
        .composition
        .state
        .lite_event_dispatcher()
        .reserve_pending_events(&client_id)
        .expect("seam should reserve the dispatched event")
        .commit();
    let request_header = PopLiteMessageRequestHeader {
        client_id: client_id.clone(),
        consumer_group: group.clone(),
        topic: CheetahString::from_static_str("parent-topic"),
        max_msg_num: 1,
        invisible_time: 60_000,
        poll_time: 30_000,
        born_time: current_millis() as i64,
        attempt_id: None,
        rpc: None,
    };

    let result = processor.execute_pop_lite_batch(&request_header, batch).await;
    let body = result
        .body
        .as_ref()
        .expect("shared core should return the stored message");
    let message = FrameView::parse(body).expect("decode shared core message");
    assert_eq!(message.body(), b"lite-body");

    // Cross a clock tick between delivery and composing the deferred reply.
    let fetched_at = current_millis();
    while current_millis() == fetched_at {
        tokio::task::yield_now().await;
    }
    let reply = compose_pop_lite_response(
        &application_remoting_command_factory(),
        &request_header,
        result,
        PopLiteResponseKind::Found,
    )
    .unwrap();
    let (mut head, _) = reply.into_embedded_response().into_parts();
    head.make_custom_header_to_net();
    let receipt = head
        .decode_command_custom_header::<PopLiteMessageResponseHeader>()
        .unwrap();
    let update = processor
        .change_order_visibility(
            &lmq_name,
            &group,
            0,
            receipt.pop_time as u64,
            current_millis() + 60_000,
            false,
        )
        .await;
    assert_eq!(update, PopLiteVisibilityUpdate::Updated);

    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        1
    );
    assert!(runtime
        .composition
        .state
        .lite_event_dispatcher()
        .pending_events(&client_id)
        .is_empty());
    assert_eq!(
        runtime
            .composition
            .state
            .lite_event_dispatcher()
            .reservation_snapshot()
            .events,
        0
    );

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}

#[tokio::test]
async fn pop_lite_real_store_preserves_attempt_order_and_requeues_until_drained() {
    let mut runtime = new_lite_test_runtime("pop-lite-attempt-requeue").await;
    seed_lite_query_state(&mut runtime);
    seed_lmq_message(&mut runtime, "child-a", b"lite-first").await;
    seed_lmq_message(&mut runtime, "child-a", b"lite-second").await;
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    let dispatcher = runtime.composition.state.lite_event_dispatcher().clone();
    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([lmq_name.clone()]));

    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    let header = |attempt_id: &'static str| PopLiteMessageRequestHeader {
        client_id: client_id.clone(),
        consumer_group: group.clone(),
        topic: CheetahString::from_static_str("parent-topic"),
        max_msg_num: 1,
        invisible_time: 60_000,
        poll_time: 30_000,
        born_time: current_millis() as i64,
        attempt_id: Some(CheetahString::from_static_str(attempt_id)),
        rpc: None,
    };

    let first = processor
        .execute_pop_lite_batch(
            &header("attempt-a"),
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve first event")
                .commit(),
        )
        .await;
    let first_body = first.body.expect("first attempt reads the first message");
    let first_message = FrameView::parse(&first_body).expect("decode first ordered message");
    assert_eq!(first_message.body(), b"lite-first");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        1
    );
    assert_eq!(dispatcher.pending_events(&client_id), vec![lmq_name.clone()]);
    assert_eq!(dispatcher.budget_snapshot().current_count, 1);

    let blocked = processor
        .execute_pop_lite_batch(
            &header("attempt-b"),
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve event for blocked attempt")
                .commit(),
        )
        .await;
    assert!(blocked.body.is_none(), "different attempt remains FIFO-blocked");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        1
    );
    assert_eq!(dispatcher.pending_events(&client_id), vec![lmq_name.clone()]);
    assert_eq!(dispatcher.budget_snapshot().current_count, 1);

    let second = processor
        .execute_pop_lite_batch(
            &header("attempt-a"),
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve event for matching attempt")
                .commit(),
        )
        .await;
    let second_body = second.body.expect("matching attempt reads the second message");
    let second_message = FrameView::parse(&second_body).expect("decode second ordered message");
    assert_eq!(second_message.body(), b"lite-second");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        2
    );
    assert!(dispatcher.pending_events(&client_id).is_empty());
    assert_eq!(dispatcher.budget_snapshot().current_count, 0);
    assert_eq!(dispatcher.reservation_snapshot().events, 0);

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}

#[tokio::test]
async fn pop_lite_real_store_applies_reset_and_consumes_empty_event() {
    let mut runtime = new_lite_test_runtime("pop-lite-offset-correction").await;
    seed_lite_query_state(&mut runtime);
    seed_lmq_message(&mut runtime, "child-a", b"lite-reset-first").await;
    seed_lmq_message(&mut runtime, "child-a", b"lite-reset-second").await;
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let empty_lmq = CheetahString::from_string(to_lmq_name("parent-topic", "child-b").expect("child-b lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    let dispatcher = runtime.composition.state.lite_event_dispatcher().clone();

    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    runtime
        .composition
        .state
        .consumer_offset_manager()
        .assign_reset_offset(&lmq_name, &group, 0, 1);
    runtime.composition.state.consumer_offset_manager().commit_offset(
        CheetahString::from_static_str("PopLiteResetConcurrentAdvance"),
        &group,
        &lmq_name,
        0,
        99,
    );
    let durable_reset_key = CheetahString::from_string(format!("{}@{}", lmq_name, group));
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .offset_table_snapshot()
            .get(&durable_reset_key)
            .and_then(|offsets| offsets.get(&0))
            .copied(),
        Some(99),
        "the reset path must conditionally replace the durable high-water mark"
    );
    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([lmq_name.clone()]));
    let header = PopLiteMessageRequestHeader {
        client_id: client_id.clone(),
        consumer_group: group.clone(),
        topic: CheetahString::from_static_str("parent-topic"),
        max_msg_num: 1,
        invisible_time: 60_000,
        poll_time: 30_000,
        born_time: current_millis() as i64,
        attempt_id: None,
        rpc: None,
    };
    let reset = processor
        .execute_pop_lite_batch(
            &header,
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve reset-offset event")
                .commit(),
        )
        .await;
    let reset_body = reset.body.expect("reset offset reads the second stored message");
    let reset_message = FrameView::parse(&reset_body).expect("decode reset-offset message");
    assert_eq!(reset_message.body(), b"lite-reset-second");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        2
    );

    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([empty_lmq]));
    let empty = processor
        .execute_pop_lite_batch(
            &header,
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve empty-store event")
                .commit(),
        )
        .await;
    assert!(empty.body.is_none());
    assert_eq!(empty.fetched_count, 0);
    assert!(dispatcher.pending_events(&client_id).is_empty());
    assert_eq!(dispatcher.budget_snapshot().current_count, 0);
    assert_eq!(dispatcher.reservation_snapshot().events, 0);

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}

#[tokio::test]
async fn pop_lite_real_store_corrects_bad_offset_before_reread() {
    let mut runtime = new_lite_test_runtime("pop-lite-bad-offset-correction").await;
    seed_lite_query_state(&mut runtime);
    seed_lmq_message(&mut runtime, "child-a", b"lite-first").await;
    seed_lmq_message(&mut runtime, "child-a", b"lite-second").await;
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    let dispatcher = runtime.composition.state.lite_event_dispatcher().clone();
    runtime.composition.state.consumer_offset_manager().commit_offset(
        CheetahString::from_static_str("PopLiteBadOffsetTest"),
        &group,
        &lmq_name,
        0,
        99,
    );
    let direct_bad_offset = runtime
        .composition
        .state
        .message_store()
        .expect("message store should remain initialized")
        .get_message(&group, &lmq_name, 0, 99, 1, None)
        .await
        .expect("bad-offset direct read returns a correction result");
    assert_eq!(direct_bad_offset.status(), Some(GetMessageStatus::OffsetOverflowBadly));
    assert_eq!(direct_bad_offset.next_begin_offset(), 2);

    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([lmq_name.clone()]));
    let header = PopLiteMessageRequestHeader {
        client_id: client_id.clone(),
        consumer_group: group.clone(),
        topic: CheetahString::from_static_str("parent-topic"),
        max_msg_num: 1,
        invisible_time: 60_000,
        poll_time: 30_000,
        born_time: current_millis() as i64,
        attempt_id: None,
        rpc: None,
    };
    let corrected = processor
        .execute_pop_lite_batch(
            &header,
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve bad-offset event")
                .commit(),
        )
        .await;

    assert!(corrected.body.is_none(), "corrected end offset has no unread message");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        2
    );
    assert!(dispatcher.pending_events(&client_id).is_empty());
    assert_eq!(dispatcher.budget_snapshot().current_count, 0);
    assert_eq!(dispatcher.reservation_snapshot().events, 0);

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}

#[tokio::test]
async fn pop_lite_real_store_initializes_missing_offset_from_retained_minimum() {
    let mut runtime = new_lite_test_runtime("pop-lite-missing-offset-minimum").await;
    seed_lite_query_state(&mut runtime);
    seed_lmq_offsets(&mut runtime, &[("child-a", 5)]);
    seed_lmq_message(&mut runtime, "child-a", b"lite-retained-minimum").await;
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    let direct = runtime
        .composition
        .state
        .message_store()
        .expect("message store remains initialized")
        .get_message(&group, &lmq_name, 0, 0, 1, None)
        .await
        .expect("retained-minimum read returns a correction result");
    assert_eq!(direct.status(), Some(GetMessageStatus::OffsetTooSmall));
    assert_eq!(direct.next_begin_offset(), 5);
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        -1
    );

    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    let dispatcher = runtime.composition.state.lite_event_dispatcher().clone();
    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([lmq_name.clone()]));
    let result = processor
        .execute_pop_lite_batch(
            &PopLiteMessageRequestHeader {
                client_id: client_id.clone(),
                consumer_group: group.clone(),
                topic: CheetahString::from_static_str("parent-topic"),
                max_msg_num: 1,
                invisible_time: 60_000,
                poll_time: 30_000,
                born_time: current_millis() as i64,
                attempt_id: None,
                rpc: None,
            },
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve retained-minimum event")
                .commit(),
        )
        .await;

    let body = result.body.expect("corrected initial read returns retained message");
    let message = FrameView::parse(&body).expect("decode retained-minimum message");
    assert_eq!(message.body(), b"lite-retained-minimum");
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        6
    );
    assert!(dispatcher.pending_events(&client_id).is_empty());
    assert_eq!(dispatcher.budget_snapshot().current_count, 0);

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}

#[tokio::test]
async fn pop_lite_unavailable_store_consumes_event_without_offset_commit() {
    let mut runtime = new_lite_test_runtime("pop-lite-store-unavailable").await;
    seed_lite_query_state(&mut runtime);
    let lmq_name = CheetahString::from_string(to_lmq_name("parent-topic", "child-a").expect("child-a lmq"));
    let client_id = CheetahString::from_static_str("client-1");
    let group = CheetahString::from_static_str("group-a");
    let dispatcher = runtime.composition.state.lite_event_dispatcher().clone();
    let _ = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    let processor = runtime
        .composition
        .state
        .pop_lite_message_processor()
        .expect("PopLite processor should initialize")
        .clone();
    runtime.shutdown_message_store_for_test().await;
    dispatcher.do_full_dispatch(&client_id, &group, &HashSet::from([lmq_name.clone()]));
    let header = PopLiteMessageRequestHeader {
        client_id: client_id.clone(),
        consumer_group: group.clone(),
        topic: CheetahString::from_static_str("parent-topic"),
        max_msg_num: 1,
        invisible_time: 60_000,
        poll_time: 30_000,
        born_time: current_millis() as i64,
        attempt_id: None,
        rpc: None,
    };
    let unavailable = processor
        .execute_pop_lite_batch(
            &header,
            dispatcher
                .reserve_pending_events(&client_id)
                .expect("reserve unavailable-store event")
                .commit(),
        )
        .await;

    assert!(unavailable.body.is_none());
    assert_eq!(unavailable.fetched_count, 0);
    assert_eq!(
        runtime
            .composition
            .state
            .consumer_offset_manager()
            .query_offset(&group, &lmq_name, 0),
        -1
    );
    assert!(dispatcher.pending_events(&client_id).is_empty());
    assert_eq!(dispatcher.budget_snapshot().current_count, 0);
    assert_eq!(dispatcher.reservation_snapshot().events, 0);

    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}
