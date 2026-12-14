// Copyright 2023 The RocketMQ Rust Authors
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

use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_protocol::protocol::body::batch_ack_builder::build_batch_ack_requests;
use rocketmq_protocol::protocol::body::batch_ack_builder::BatchAckInput;
use rocketmq_protocol::protocol::header::ack_message_request_header::AckMessageRequestHeader;
use rocketmq_protocol::protocol::header::change_invisible_time_request_header::ChangeInvisibleTimeRequestHeader;
use rocketmq_protocol::protocol::header::change_invisible_time_response_header::ChangeInvisibleTimeResponseHeader;
use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
use rocketmq_store::AckMsg;
use rocketmq_store::BatchAckMsg;

use super::*;

#[tokio::test]
async fn pop_ack_and_visibility_change_persist_recovery_properties() {
    let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test("pop-ack-properties").await;
    let topic = "PopOrderTopic";
    let group = "PopOrderGroup";
    runtime.seed_pop_topic_and_group_for_test(topic, group);
    runtime.start_message_store_for_test().await.unwrap();
    let admin = runtime.admin_runtime_for_test();
    let source = crate::test_support::append_message(topic.into(), Bytes::from_static(b"order"));
    assert!(admin.put_message(source).await.unwrap().is_ok());
    runtime.reput_message_store_once_for_test().await;
    let (processor, _) = runtime.init_processor_checked().unwrap();
    let offset = admin.message_store().unwrap().get_max_phy_offset();
    let pop_time = current_millis() as i64;
    let receipt: CheetahString =
        ExtraInfoUtil::build_extra_info_with_offset(0, pop_time, 60_000, 3, topic, "broker-a", 0, 0).into();
    let mut ack = RemotingCommand::create_request_command(
        RequestCode::AckMessage,
        AckMessageRequestHeader {
            topic: topic.into(),
            consumer_group: group.into(),
            queue_id: 0,
            offset: 0,
            extra_info: receipt.clone(),
            lite_topic: None,
            topic_request_header: None,
        },
    );
    ack.make_custom_header_to_net();
    assert_eq!(
        ResponseCode::from(process_broker_request(&processor, &mut ack).await.code()),
        ResponseCode::Success
    );
    let mut change = RemotingCommand::create_request_command(
        RequestCode::ChangeMessageInvisibleTime,
        ChangeInvisibleTimeRequestHeader {
            topic: topic.into(),
            consumer_group: group.into(),
            queue_id: 0,
            offset: 0,
            extra_info: receipt,
            invisible_time: 90_000,
            suspend: false,
            lite_topic: None,
            topic_request_header: None,
        },
    );
    change.make_custom_header_to_net();
    let response = process_broker_request(&processor, &mut change).await;
    assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
    let changed = response
        .decode_command_custom_header::<ChangeInvisibleTimeResponseHeader>()
        .unwrap();
    let ack_id = format!("{topic}@0@0@{group}@{pop_time}@broker-a@ack");
    let ck_id = format!("{topic}@0@0@{group}@{}@broker-a@ck", changed.pop_time);
    let expected = [
        (&ack_id, pop_time + 60_000),
        (
            &ck_id,
            changed.pop_time as i64 + changed.invisible_time - PopAckConstants::ACK_TIME_INTERVAL,
        ),
        (&ack_id, pop_time + 60_000),
    ];
    let mut position = offset;
    for (id, delivery) in expected {
        let stored = admin
            .message_store()
            .unwrap()
            .look_stored_message_by_offset(position)
            .expect("persisted POP record");
        assert_eq!(
            stored.property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
            Some(id.as_str())
        );
        assert_eq!(
            stored
                .property(MessageConst::PROPERTY_TIMER_DELIVER_MS)
                .unwrap()
                .parse::<u64>()
                .unwrap(),
            delivery as u64
        );
        assert_eq!(stored.property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("3"));
        let tag = if id == &ack_id {
            let ack = AckMsg::decode(stored.body().unwrap()).unwrap();
            assert_eq!(ack.queue_id, 0);
            PopAckConstants::ACK_TAG
        } else {
            PopAckConstants::CK_TAG
        };
        assert_eq!(stored.tags(), Some(tag));
        position += i64::from(stored.store_size());
    }
    assert_eq!(position, admin.message_store().unwrap().get_max_phy_offset());
    drop(processor);
    drop(admin);
    runtime.finish_commit_log_readback_test().await;
}

#[tokio::test]
async fn pop_batch_ack_fallback_targets_the_receipt_revive_queue() {
    let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test("pop-batch-ack-routing").await;
    let topic = "PopBatchTopic";
    let group = "PopBatchGroup";
    runtime.seed_pop_topic_and_group_for_test(topic, group);
    runtime.start_message_store_for_test().await.unwrap();
    let admin = runtime.admin_runtime_for_test();
    for _ in 0..2 {
        let source = crate::test_support::append_message(topic.into(), Bytes::from_static(b"order"));
        assert!(admin.put_message(source).await.unwrap().is_ok());
    }
    runtime.reput_message_store_once_for_test().await;
    let (processor, _) = runtime.init_processor_checked().unwrap();
    let offset = admin.message_store().unwrap().get_max_phy_offset();
    let pop_time = current_millis() as i64;
    let handles = [0, 1].map(|offset| {
        ExtraInfoUtil::build_extra_info_with_offset(0, pop_time, 60_000, 3, topic, "broker-a", 0, offset)
    });
    let inputs = [0, 1].map(|entry_index| BatchAckInput {
        entry_index,
        consumer_group: group,
        topic,
        receipt_handle: &handles[entry_index],
    });
    let batch = build_batch_ack_requests(&inputs).requests.pop().unwrap();
    let mut request = RemotingCommand::create_request_command(RequestCode::BatchAckMessage, EmptyHeader {})
        .set_body(batch.body.encode().unwrap());
    assert_eq!(
        ResponseCode::from(process_broker_request(&processor, &mut request).await.code()),
        ResponseCode::Success
    );
    let stored = admin
        .message_store()
        .unwrap()
        .look_stored_message_by_offset(offset)
        .expect("persisted batch ACK");
    assert_eq!(stored.tags(), Some(PopAckConstants::BATCH_ACK_TAG));
    let batch = BatchAckMsg::decode(stored.body().unwrap()).unwrap();
    assert_eq!(batch.ack_msg.queue_id, 0);
    assert_eq!(batch.ack_offset_list, [0, 1]);
    assert_eq!(stored.property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("3"));
    drop(processor);
    drop(admin);
    runtime.finish_commit_log_readback_test().await;
}
