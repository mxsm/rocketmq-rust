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

use rocketmq_model::message::StoreMeta;
use rocketmq_protocol::message::frame::encode_frame;

use super::*;

#[tokio::test]
async fn pop_empty_outcomes_do_not_require_success_delivery_headers() {
    let runtime = crate::runtime::test_client_runtime("pop-empty-response-contract");
    let instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        "pop-empty-response-client",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().expect("client API");
    let outcomes = [
        (ResponseCode::PollingTimeout, PopStatus::PollingNotFound),
        (ResponseCode::PullNotFound, PopStatus::PollingNotFound),
        (ResponseCode::PollingFull, PopStatus::PollingFull),
    ]
    .map(|(code, expected)| {
        let result = api.process_pop_response(
            &CheetahString::from_static_str("broker-a"),
            RemotingCommand::create_response_command_with_code(code),
            &CheetahString::from_static_str("TopicA"),
            false,
        );
        (expected, result)
    });
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());

    for (expected, result) in outcomes {
        let result = result.expect("empty/polling outcomes do not carry Found-only delivery metadata");
        assert_eq!(result.pop_status, expected);
        assert!(result.msg_found_list.is_some_and(|messages| messages.is_empty()));
    }
}

#[tokio::test]
async fn pop_found_without_start_offsets_builds_receipts_per_topic_queue() {
    let runtime = crate::runtime::test_client_runtime("pop-found-response-contract");
    let mut config = ClientConfig::default();
    config.set_namespace(CheetahString::from_static_str("ns"));
    let instance = MQClientInstance::new_arc(
        config,
        0,
        "pop-found-response-client",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().expect("client API");
    // ("ns%TopicA1", 2) and ("ns%TopicA", 12) once shared one formatted cache key.
    let queues = [
        ("ns%TopicA", 1, 5),
        ("ns%TopicA", 1, 6),
        ("ns%TopicA1", 2, 7),
        ("ns%TopicA", 12, 8),
    ];
    let mut body = bytes::BytesMut::new();
    for (topic, queue_id, queue_offset) in queues {
        let message = StoredMessage {
            topic: topic.into(),
            body: Some(bytes::Bytes::from_static(b"body")),
            meta: StoreMeta {
                queue_id,
                queue_offset,
                ..Default::default()
            },
            ..Default::default()
        };
        encode_frame(&message, &mut body).expect("message should encode");
    }
    let mut response = RemotingCommand::create_success_response_command_with_header(PopMessageResponseHeader {
        pop_time: 1_700_000_000_123,
        invisible_time: 30_000,
        revive_qid: 2,
        ..Default::default()
    })
    .set_body(body.freeze());
    response.make_custom_header_to_net();

    let result = api.process_pop_response(&"broker-a".into(), response, &"ns%TopicA".into(), false);
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());

    let messages = result
        .expect("a Found response should decode")
        .msg_found_list
        .expect("Found carries messages");
    let extra_info = |topic, queue_id, first_offset| {
        ExtraInfoUtil::build_extra_info(first_offset, 1_700_000_000_123, 30_000, 2, topic, "broker-a", queue_id)
    };
    let expected = [
        format!("{} 5", extra_info("ns%TopicA", 1, 5)),
        format!("{} 6", extra_info("ns%TopicA", 1, 5)),
        format!("{} 7", extra_info("ns%TopicA1", 2, 7)),
        format!("{} 8", extra_info("ns%TopicA", 12, 8)),
    ];
    assert_eq!(messages.len(), expected.len());
    for (message, expected) in messages.iter().zip(expected) {
        assert_eq!(message.property(MessageConst::PROPERTY_POP_CK), Some(expected.as_str()));
        assert_eq!(
            message.property(MessageConst::PROPERTY_FIRST_POP_TIME),
            Some("1700000000123")
        );
        assert_eq!(message.topic().as_str(), "TopicA");
        let receipt =
            ExtraInfoUtil::parse_ack_extra_info(message.property(MessageConst::PROPERTY_POP_CK).unwrap()).unwrap();
        assert_eq!(receipt.broker_name, "broker-a");
    }
}

#[tokio::test]
async fn pop_lmq_receipts_use_retry_queue_offsets_on_redelivery() {
    let runtime = crate::runtime::test_client_runtime("pop-lmq-retry");
    let instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        "pop-lmq-retry-client",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().expect("client API");
    let lmq = "%LMQ%orders";
    let mut body = bytes::BytesMut::new();
    for (topic, queue_id, queue_offset, retries, dispatch_offset) in [
        ("physical", 3, 90, 0, "100"),
        ("%RETRY%group_%LMQ%orders", 0, 7, 1, "98"),
        ("%RETRY%group+%LMQ%orders", 0, 8, 2, "99"),
    ] {
        let mut message = StoredMessage {
            topic: topic.into(),
            body: Some(bytes::Bytes::from_static(b"body")),
            meta: StoreMeta {
                queue_id,
                queue_offset,
                reconsume_times: retries,
                ..Default::default()
            },
            ..Default::default()
        };
        message
            .properties
            .set(MessageConst::PROPERTY_INNER_MULTI_DISPATCH, lmq)
            .unwrap();
        message
            .properties
            .set(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET, dispatch_offset)
            .unwrap();
        if retries == 1 {
            message
                .properties
                .set(MessageConst::PROPERTY_FIRST_POP_TIME, "900")
                .unwrap();
        }
        encode_frame(&message, &mut body).unwrap();
    }
    let mut response = RemotingCommand::create_success_response_command_with_header(PopMessageResponseHeader {
        pop_time: 1_700_000_000_123,
        invisible_time: 30_000,
        revive_qid: 2,
        start_offset_info: Some("0 0 99;1 0 6;2 0 7".into()),
        msg_offset_info: Some("0 0 100;1 0 7;2 0 8".into()),
        ..Default::default()
    })
    .set_body(body.freeze());
    response.make_custom_header_to_net();

    let result = api.process_pop_response(&"broker-a".into(), response, &lmq.into(), false);
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());

    let messages = result.unwrap().msg_found_list.unwrap();
    let expected = [("0", 99, 100), ("1", 6, 7), ("2", 7, 8)];
    assert_eq!(messages.len(), expected.len());
    for (message, receipt_fields) in messages.iter().zip(expected) {
        let ck = message.property(MessageConst::PROPERTY_POP_CK).expect("POP receipt");
        let receipt = ExtraInfoUtil::parse_ack_extra_info(ck).unwrap();
        assert_eq!(
            (receipt.retry, receipt.ck_queue_offset, receipt.queue_offset),
            receipt_fields
        );
        let first_pop = if receipt.retry == "1" { "900" } else { "1700000000123" };
        assert_eq!(message.property(MessageConst::PROPERTY_FIRST_POP_TIME), Some(first_pop));
        assert_eq!(receipt.pop_time, 1_700_000_000_123);
        assert_eq!(message.topic().as_str(), lmq);
    }
}

// Receipts are matched to the Broker's offset list by position. Skipping the bad record would
// give the message after it the bad record's offset, so decoding stops there instead.
#[tokio::test]
async fn pop_stops_at_an_undecodable_message_and_returns_it_with_its_own_receipt() {
    let runtime = crate::runtime::test_client_runtime("pop-undecodable-record");
    let instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        "pop-undecodable-record-client",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().expect("client API");
    let compressed = rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag::COMPRESSED_FLAG
        | rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    let mut body = bytes::BytesMut::new();
    for (queue_offset, sys_flag) in [(5, 0), (6, compressed), (7, 0)] {
        let message = StoredMessage {
            topic: "TopicA".into(),
            body: Some(bytes::Bytes::from_static(b"not a zlib stream")),
            meta: StoreMeta {
                queue_id: 1,
                queue_offset,
                commit_log_offset: 1_000 + queue_offset,
                sys_flag: rocketmq_model::message::SysFlag::from_bits(sys_flag),
                ..Default::default()
            },
            ..Default::default()
        };
        encode_frame(&message, &mut body).expect("message should encode");
    }
    let mut start = String::new();
    ExtraInfoUtil::build_start_offset_info(&mut start, "TopicA", 1, 5);
    let mut offsets = String::new();
    ExtraInfoUtil::build_msg_offset_info(&mut offsets, "TopicA", 1, &[5, 6, 7]);
    let mut response = RemotingCommand::create_success_response_command_with_header(PopMessageResponseHeader {
        pop_time: 1_700_000_000_123,
        invisible_time: 30_000,
        revive_qid: 2,
        start_offset_info: Some(start.into()),
        msg_offset_info: Some(offsets.into()),
        ..Default::default()
    })
    .set_body(body.freeze());
    response.make_custom_header_to_net();

    let result = api.process_pop_response(&"broker-a".into(), response, &"TopicA".into(), false);
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());

    let mut result = result.expect("an undecodable record must not fail the whole response");
    let messages = result.msg_found_list.take().expect("Found carries messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].queue_offset(), 5);
    let receipt =
        ExtraInfoUtil::parse_ack_extra_info(messages[0].property(MessageConst::PROPERTY_POP_CK).unwrap()).unwrap();
    assert_eq!(receipt.queue_offset, 5);

    // The undecodable record keeps what identifies it and gets the receipt of its position, so a
    // consumer can have it moved to the dead-letter queue and acknowledge it.
    let undecodable = result.undecodable.expect("the undecodable record is returned");
    assert_eq!(undecodable.topic().as_str(), "TopicA");
    assert_eq!(undecodable.body, None);
    assert_eq!(
        (
            undecodable.meta.queue_id,
            undecodable.meta.queue_offset,
            undecodable.meta.commit_log_offset
        ),
        (1, 6, 1_006)
    );
    let receipt =
        ExtraInfoUtil::parse_ack_extra_info(undecodable.property(MessageConst::PROPERTY_POP_CK).unwrap()).unwrap();
    assert_eq!(
        (
            receipt.ck_queue_offset,
            receipt.queue_id,
            receipt.queue_offset,
            receipt.broker_name
        ),
        (5, 1, 6, "broker-a")
    );
}

#[tokio::test]
async fn pop_unknown_status_and_incomplete_found_response_remain_errors() {
    let runtime = crate::runtime::test_client_runtime("pop-invalid-response-contract");
    let instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        "pop-invalid-response-client",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().expect("client API");
    let missing_header =
        RemotingCommand::create_response_command_with_code(ResponseCode::Success).set_body(bytes::Bytes::new());
    let responses = [
        RemotingCommand::create_response_command_with_code(ResponseCode::SystemError),
        RemotingCommand::create_response_command_with_code(ResponseCode::Success),
        missing_header,
    ];
    let rejected = responses.map(|response| {
        api.process_pop_response(&"broker-a".into(), response, &"TopicA".into(), false)
            .is_err()
    });
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());
    assert_eq!(
        rejected, [true; 3],
        "Found still requires delivery body/header and unknown status is not empty"
    );
}

#[tokio::test]
async fn pop_lite_skipped_dispatch_keeps_the_next_order_count_aligned() {
    let runtime = crate::runtime::test_client_runtime("pop-lite-counts");
    let instance = MQClientInstance::new_arc(
        ClientConfig::default(),
        0,
        "pop-lite-counts",
        None,
        runtime.component("instance"),
        runtime.telemetry_handle().clone(),
        runtime.pool().request_future_holder(),
    );
    let api = instance.get_mq_client_api_impl().unwrap();
    let mut body = bytes::BytesMut::new();
    for queue in ["a", "a,b", "c"] {
        let mut message = StoredMessage {
            topic: "parent".into(),
            body: Some(bytes::Bytes::from_static(b"body")),
            ..Default::default()
        };
        message
            .properties
            .set(MessageConst::PROPERTY_INNER_MULTI_DISPATCH, queue)
            .unwrap();
        message
            .properties
            .set(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET, "15")
            .unwrap();
        encode_frame(&message, &mut body).unwrap();
    }
    let mut response = RemotingCommand::create_success_response_command_with_header(PopLiteMessageResponseHeader {
        pop_time: 1700000000123,
        invisible_time: 30000,
        revive_qid: 2,
        order_count_info: Some("3;5;0 7 9".into()),
        ..Default::default()
    })
    .set_body(body.freeze());
    response.make_custom_header_to_net();
    let result = api.process_pop_lite_response(&"broker-a".into(), response, &"parent".into());
    assert!(api.shutdown_graceful(Duration::from_secs(1)).await);
    drop(api);
    drop(instance);
    assert!(runtime.shutdown().await.is_healthy());
    let messages = result.unwrap().msg_found_list.unwrap();
    assert_eq!(
        messages.iter().map(|m| m.meta.reconsume_times).collect::<Vec<_>>(),
        [3, 0, 9]
    );
}
