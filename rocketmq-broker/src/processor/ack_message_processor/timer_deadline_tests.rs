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

use rocketmq_store::BrokerReadStore;
use rocketmq_store::PopCheckPoint;

use rocketmq_runtime::common::time_utils::current_millis;

use super::*;
use crate::processor::processor_service::pop_buffer_merge_service::retirement_tests::Fixture;

#[tokio::test]
async fn fallback_ack_records_an_absolute_timer_deadline_in_the_real_store() {
    let mut fixture = Fixture::new().await;
    let retired = fixture.retire_unacknowledged_checkpoint().await;
    fixture.timer_fields.lock().clear();
    let before = fixture
        .broker
        .runtime_state_mut()
        .message_store()
        .unwrap()
        .get_max_phy_offset();
    let state = fixture.broker.runtime_state_mut();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&state.consumer_order_info_manager_handle()),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let pop_time = retired.get_ck().pop_time;
    let invisible_time = 60_000;
    let extra_info = ExtraInfoUtil::build_extra_info_with_offset(
        100,
        pop_time,
        invisible_time,
        0,
        "retirement-topic",
        "retirement-broker",
        0,
        100,
    );
    let header = AckMessageRequestHeader {
        topic: "retirement-topic".into(),
        consumer_group: "retirement-group".into(),
        queue_id: 0,
        offset: 100,
        extra_info: extra_info.into(),
        lite_topic: None,
        topic_request_header: None,
    };
    let mut response = application_remoting_command_factory().create_success_response_command();
    let result = processor
        .append_ack(Some(header), &mut response, None, &"test".into(), None)
        .await;
    fixture.flush();
    let fields = fixture.timer_fields.lock().clone();
    let appended = fixture
        .broker
        .runtime_state_mut()
        .message_store()
        .unwrap()
        .get_max_phy_offset();
    drop(processor);
    fixture.close().await;

    assert!(result.is_ok());
    assert!(
        appended > before,
        "a late ACK after retirement must take the real durable fallback"
    );
    assert_eq!(fields, vec![((pop_time + invisible_time) as u64, 0)]);
}

/// Broker and group ACK totals.
fn ack_counts(stats: &BrokerStatsManager, cluster: &str) -> [i64; 2] {
    [
        (BrokerStatsManager::BROKER_ACK_NUMS, cluster),
        (BrokerStatsManager::GROUP_ACK_NUMS, "retirement-topic@retirement-group"),
    ]
    .map(|(name, key)| {
        stats
            .get_stats_item(name, key)
            .map_or(0, |item| item.get_value() as i64)
    })
}

/// Fills queue 0 with `count` messages and waits until the consume queue shows them.
async fn put_messages(fixture: &mut Fixture, count: i64) {
    let topic = CheetahString::from_static_str("retirement-topic");
    let admin = fixture.broker.admin_runtime_for_test();
    for _ in 0..count {
        let message = crate::test_support::append_message(topic.clone(), bytes::Bytes::from_static(b"body"));
        assert!(admin.put_message(message).await.unwrap().is_ok());
    }
    let store = fixture.broker.runtime_state_mut().message_store().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while store.get_max_offset_in_queue(&topic, 0) < count {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("consume queue should catch up");
}

#[tokio::test]
async fn single_and_batch_acks_are_counted_in_the_broker_and_group_statistics() {
    let mut fixture = Fixture::new().await;
    put_messages(&mut fixture, 1).await;
    let state = fixture.broker.runtime_state_mut();
    let stats = state.broker_stats_manager_handle();
    let cluster = state.broker_config().broker_identity.broker_cluster_name.clone();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&state.consumer_order_info_manager_handle()),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let pop_time = current_millis() as i64;
    let extra_info =
        ExtraInfoUtil::build_extra_info_with_offset(0, pop_time, 60_000, 0, "retirement-topic", "broker", 0, 0);
    let header = AckMessageRequestHeader {
        topic: "retirement-topic".into(),
        consumer_group: "retirement-group".into(),
        queue_id: 0,
        offset: 0,
        extra_info: extra_info.into(),
        lite_topic: None,
        topic_request_header: None,
    };
    // Bit 0 acknowledges offset 0; bit 6 is past the end of the queue and is not counted.
    let batch: BatchAck = serde_json::from_value(serde_json::json!({
        "c": "retirement-group", "t": "retirement-topic", "r": "0", "so": 0, "q": 0, "rq": 0,
        "pt": pop_time, "it": 60_000, "b": "QQ=="
    }))
    .unwrap();
    let mut response = application_remoting_command_factory().create_success_response_command();
    let counts = |stats: &BrokerStatsManager| {
        [
            (BrokerStatsManager::BROKER_ACK_NUMS, cluster.as_str()),
            (BrokerStatsManager::GROUP_ACK_NUMS, "retirement-topic@retirement-group"),
        ]
        .map(|(name, key)| stats.get_stats_item(name, key).map_or(0, |item| item.get_value()))
    };

    let single = processor
        .append_ack(Some(header), &mut response, None, &"test".into(), None)
        .await;
    let after_single = counts(&stats);
    let batched = processor
        .append_ack(None, &mut response, Some(batch), &"test".into(), Some(&"broker".into()))
        .await;
    let after_batch = counts(&stats);
    drop(processor);
    fixture.close().await;

    assert!(single.is_ok() && batched.is_ok());
    assert_eq!(after_single, [1, 1]);
    assert_eq!(after_batch, [2, 2]);
}

#[tokio::test]
async fn accepted_ordered_single_and_batch_acks_are_counted_once() {
    let mut fixture = Fixture::new().await;
    put_messages(&mut fixture, 1).await;
    let state = fixture.broker.runtime_state_mut();
    let stats = state.broker_stats_manager_handle();
    let order_info = state.consumer_order_info_manager_handle();
    let cluster = state.broker_config().broker_identity.broker_cluster_name.clone();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&order_info),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let pop_time = current_millis();
    order_info.update(
        "attempt-1".into(),
        false,
        &"retirement-topic".into(),
        &"retirement-group".into(),
        0,
        pop_time,
        60_000,
        vec![0, 1],
        &mut String::new(),
    );
    let header = |offset: i64| AckMessageRequestHeader {
        topic: "retirement-topic".into(),
        consumer_group: "retirement-group".into(),
        queue_id: 0,
        offset,
        extra_info: ExtraInfoUtil::build_extra_info_with_offset(
            0,
            pop_time as i64,
            60_000,
            POP_ORDER_REVIVE_QUEUE,
            "retirement-topic",
            "broker",
            0,
            offset,
        )
        .into(),
        lite_topic: None,
        topic_request_header: None,
    };
    // Bit 0 acknowledges offset 0.
    let batch: BatchAck = serde_json::from_value(serde_json::json!({
        "c": "retirement-group", "t": "retirement-topic", "r": "0", "so": 0, "q": 0,
        "rq": POP_ORDER_REVIVE_QUEUE, "pt": pop_time, "it": 60_000, "b": "AQ=="
    }))
    .unwrap();
    let mut response = application_remoting_command_factory().create_success_response_command();
    let counts = |stats: &BrokerStatsManager| {
        [
            (BrokerStatsManager::BROKER_ACK_NUMS, cluster.as_str()),
            (BrokerStatsManager::GROUP_ACK_NUMS, "retirement-topic@retirement-group"),
        ]
        .map(|(name, key)| stats.get_stats_item(name, key).map_or(0, |item| item.get_value()))
    };

    let batched = processor
        .append_ack(None, &mut response, Some(batch), &"test".into(), Some(&"broker".into()))
        .await;
    let after_batch = counts(&stats);
    let single = processor
        .append_ack(Some(header(1)), &mut response, None, &"test".into(), None)
        .await;
    let after_single = counts(&stats);
    // Offset 0 is already committed, so this ack changes nothing and is not counted.
    let stale = processor
        .append_ack(Some(header(0)), &mut response, None, &"test".into(), None)
        .await;
    let after_stale = counts(&stats);
    drop(processor);
    fixture.close().await;

    assert!(batched.is_ok() && single.is_ok() && stale.is_ok());
    assert_eq!(after_batch, [1, 1]);
    assert_eq!(after_single, [2, 2]);
    assert_eq!(after_stale, [2, 2]);
}

#[tokio::test]
async fn an_ack_whose_fallback_write_fails_is_not_counted() {
    let mut fixture = Fixture::new().await;
    let state = fixture.broker.runtime_state_mut();
    let stats = state.broker_stats_manager_handle();
    let cluster = state.broker_config().broker_identity.broker_cluster_name.clone();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&state.consumer_order_info_manager_handle()),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability {
            escape_bridge: Weak::new(),
        },
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let pop_time = current_millis() as i64;
    let extra_info =
        ExtraInfoUtil::build_extra_info_with_offset(0, pop_time, 60_000, 0, "retirement-topic", "broker", 0, 0);
    let header = AckMessageRequestHeader {
        topic: "retirement-topic".into(),
        consumer_group: "retirement-group".into(),
        queue_id: 0,
        offset: 0,
        extra_info: extra_info.into(),
        lite_topic: None,
        topic_request_header: None,
    };
    let mut response = application_remoting_command_factory().create_success_response_command();

    let result = processor
        .append_ack(Some(header), &mut response, None, &"test".into(), None)
        .await;
    let counts = [
        (BrokerStatsManager::BROKER_ACK_NUMS, cluster.as_str()),
        (BrokerStatsManager::GROUP_ACK_NUMS, "retirement-topic@retirement-group"),
    ]
    .map(|(name, key)| stats.get_stats_item(name, key).map_or(0, |item| item.get_value()));
    drop(processor);
    fixture.close().await;

    assert!(result.is_ok());
    assert_eq!(ResponseCode::from(response.code()), ResponseCode::ServiceNotAvailable);
    assert_eq!(counts, [0, 0]);
}

#[tokio::test]
async fn an_ack_at_the_queue_maximum_is_not_counted() {
    let mut fixture = Fixture::new().await;
    put_messages(&mut fixture, 1).await;
    let state = fixture.broker.runtime_state_mut();
    let stats = state.broker_stats_manager_handle();
    let cluster = state.broker_config().broker_identity.broker_cluster_name.clone();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&state.consumer_order_info_manager_handle()),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let pop_time = current_millis() as i64;
    let extra_info =
        ExtraInfoUtil::build_extra_info_with_offset(0, pop_time, 60_000, 0, "retirement-topic", "broker", 0, 1);
    // Offset 0 is the only message, so the maximum offset 1 is past the end.
    let mut request = RemotingCommand::create_request_command(
        RequestCode::AckMessage,
        AckMessageRequestHeader {
            topic: "retirement-topic".into(),
            consumer_group: "retirement-group".into(),
            queue_id: 0,
            offset: 1,
            extra_info: extra_info.into(),
            lite_topic: None,
            topic_request_header: None,
        },
    );
    request.make_custom_header_to_net();
    // Bits 0 and 1 acknowledge offsets 0 and 1.
    let batch: BatchAck = serde_json::from_value(serde_json::json!({
        "c": "retirement-group", "t": "retirement-topic", "r": "0", "so": 0, "q": 0, "rq": 0,
        "pt": pop_time, "it": 60_000, "b": "Aw=="
    }))
    .unwrap();

    let single = processor
        .process_ack(&mut request, &"test".into())
        .await
        .unwrap()
        .unwrap();
    let after_single = ack_counts(&stats, &cluster);
    let mut response = application_remoting_command_factory().create_success_response_command();
    let batched = processor
        .append_ack(None, &mut response, Some(batch), &"test".into(), Some(&"broker".into()))
        .await;
    let after_batch = ack_counts(&stats, &cluster);
    drop(processor);
    fixture.close().await;

    assert_eq!(ResponseCode::from(single.code()), ResponseCode::NoMessage);
    assert!(batched.is_ok());
    assert_eq!(after_single, [0, 0]);
    assert_eq!(after_batch, [1, 1]);
}

#[tokio::test]
async fn a_buffered_batch_ack_counts_only_the_offsets_its_checkpoint_holds() {
    let mut fixture = Fixture::new().await;
    put_messages(&mut fixture, 3).await;
    let pop_time = current_millis() as i64;
    // The queue holds offsets 0 to 2, but this checkpoint only popped offset 0.
    let point = PopCheckPoint {
        topic: "retirement-topic".into(),
        cid: "retirement-group".into(),
        queue_id: 0,
        pop_time,
        invisible_time: 60_000,
        start_offset: 0,
        num: 1,
        queue_offset_diff: vec![0],
        broker_name: Some("broker".into()),
        ..Default::default()
    };
    fixture.merge.add_ck(&point, 0, -1, 1).await.unwrap();
    // A filtered POP returned offsets 0 and 2 only.
    let sparse = PopCheckPoint {
        pop_time: pop_time + 1,
        num: 2,
        queue_offset_diff: vec![0, 2],
        ..point.clone()
    };
    fixture.merge.add_ck(&sparse, 0, -1, 3).await.unwrap();
    let state = fixture.broker.runtime_state_mut();
    let stats = state.broker_stats_manager_handle();
    let cluster = state.broker_config().broker_identity.broker_cluster_name.clone();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&state.consumer_offset_manager_handle()),
        AckMessageOrderCapability::new(&state.consumer_order_info_manager_handle()),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let batch = |pop_time: i64, bit_set: &str| -> BatchAck {
        serde_json::from_value(serde_json::json!({
            "c": "retirement-group", "t": "retirement-topic", "r": "0", "so": 0, "q": 0, "rq": 0,
            "pt": pop_time, "it": 60_000, "b": bit_set
        }))
        .unwrap()
    };
    let mut response = application_remoting_command_factory().create_success_response_command();

    // Bits 1 and 2: neither offset is in the checkpoint.
    let invalid = processor
        .append_ack(
            None,
            &mut response,
            Some(batch(pop_time, "Bg==")),
            &"test".into(),
            Some(&"broker".into()),
        )
        .await;
    let after_invalid = ack_counts(&stats, &cluster);
    // Bits 0 and 1: only offset 0 is in the checkpoint.
    let partial = processor
        .append_ack(
            None,
            &mut response,
            Some(batch(pop_time, "Aw==")),
            &"test".into(),
            Some(&"broker".into()),
        )
        .await;
    let after_partial = ack_counts(&stats, &cluster);
    // Bit 1 is offset 1, which the sparse checkpoint never delivered.
    let skipped = processor
        .append_ack(
            None,
            &mut response,
            Some(batch(sparse.pop_time, "Ag==")),
            &"test".into(),
            Some(&"broker".into()),
        )
        .await;
    let after_skipped = ack_counts(&stats, &cluster);
    let bits_after_skipped = fixture.buffered_bits(&sparse);
    // Bit 2 is offset 2, the second message of the sparse checkpoint.
    let delivered = processor
        .append_ack(
            None,
            &mut response,
            Some(batch(sparse.pop_time, "BA==")),
            &"test".into(),
            Some(&"broker".into()),
        )
        .await;
    let after_delivered = ack_counts(&stats, &cluster);
    let bits_after_delivered = fixture.buffered_bits(&sparse);
    drop(processor);
    fixture.close().await;

    assert!(invalid.is_ok() && partial.is_ok() && skipped.is_ok() && delivered.is_ok());
    assert_eq!(after_invalid, [0, 0]);
    assert_eq!(after_partial, [1, 1]);
    assert_eq!((after_skipped, bits_after_skipped), ([1, 1], 0));
    assert_eq!((after_delivered, bits_after_delivered), ([2, 2], 0b10));
}
