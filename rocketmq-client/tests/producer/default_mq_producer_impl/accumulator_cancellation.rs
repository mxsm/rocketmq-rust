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

async fn held_batch_fixture() -> (TargetedRouteFixture, DefaultMQProducer, MessageQueue, Arc<BatchAckGate>) {
    let fixture = TargetedRouteFixture::start().await;
    let producer = batch_producer(&fixture, true, 4 * 1024 * 1024, 30_000, 5);
    let gate = Arc::new(BatchAckGate::default());
    *fixture.processor.batch_ack_gate.lock().unwrap() = Some(gate.clone());
    let mut ack = RemotingCommand::create_success_response_command_with_header(SendMessageResponseHeader::new(
        "offset-first,offset-second".into(),
        2,
        71,
        None,
        None,
        None,
    ));
    ack.try_make_custom_header_to_net().unwrap();
    fixture.processor.primary_responses.lock().unwrap().push_back(ack);
    (
        fixture,
        producer,
        MessageQueue::from_parts("targeted-topic", "broker-a", 2),
        gate,
    )
}

fn batch_producer(
    fixture: &TargetedRouteFixture,
    auto_batch: bool,
    max: u32,
    delay_ms: u32,
    hold_bytes: u64,
) -> DefaultMQProducer {
    let mut producer = DefaultMQProducer::builder(fixture.runtime.clone())
        .producer_group("cancelled-batch-producer")
        .auto_batch(auto_batch)
        .max_message_size(max)
        .batch_max_delay_ms(delay_ms)
        .batch_max_bytes(hold_bytes)
        .build();
    producer.set_send_message_with_vip_channel(false);
    producer.init_produce_accumulator();
    let core = producer.default_mqproducer_impl.as_ref().unwrap();
    core.store_state(ProducerState::Running, Ordering::SeqCst);
    core.set_service_state(ServiceState::Running);
    core.bind_client_instance(&fixture.instance).unwrap();
    producer.produce_accumulator().unwrap().start().unwrap();
    producer
}

fn member(id: &'static str) -> Message {
    let mut message = Message::builder()
        .topic("targeted-topic")
        .body_slice(b"item")
        .build_unchecked();
    message.put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(), id.into());
    message
}

#[tokio::test]
async fn cancelled_auto_batch_threshold_sender_still_completes_the_other_receipt_once() {
    let (fixture, producer, queue, gate) = held_batch_fixture().await;
    let mut first = Box::pin(producer.send_to_queue(member("first"), queue.clone()));
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut flusher = Box::pin(producer.send_to_queue(member("second"), queue));
    tokio::select! {
        _ = gate.received.notified() => {}
        outcome = &mut flusher => panic!("threshold sender completed before the broker ACK: {outcome:?}"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("broker never received the batch"),
    }
    drop(flusher);
    gate.release.notify_one();
    let receipt = tokio::time::timeout(Duration::from_secs(3), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.msg_id.as_deref(), Some("first"));
    assert_eq!(receipt.offset_msg_id.as_deref(), Some("offset-first"));
    assert_eq!(receipt.queue_offset, 71);
    assert_eq!(fixture.processor.primary_sends.load(Ordering::SeqCst), 1);
    producer.produce_accumulator().unwrap().shutdown_async().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn cancelled_auto_batch_flush_on_shutdown_completes_each_async_callback_once() {
    assert_async_batch_callbacks(true).await;
}

#[tokio::test]
async fn cancelled_auto_batch_submitters_leave_their_callbacks_and_receipts_owned() {
    assert_async_batch_callbacks(false).await;
}

async fn assert_async_batch_callbacks(shutdown_before_ack: bool) {
    let (fixture, producer, queue, gate) = held_batch_fixture().await;
    let (sent, mut outcomes) = tokio::sync::mpsc::unbounded_channel();
    for id in ["first", "second"] {
        let sent = sent.clone();
        let callback: ArcSendCallback = Arc::new(move |receipt: Option<&SendResult>, error: Option<&ClientError>| {
            sent.send((id, receipt.cloned(), error.is_some())).unwrap();
        });
        producer
            .send_by_accumulator(member(id), Some(queue.clone()), Some(callback))
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), gate.received.notified())
        .await
        .unwrap();
    let accumulator = producer.produce_accumulator().unwrap();
    if shutdown_before_ack {
        tokio::time::timeout(Duration::from_secs(3), accumulator.shutdown_async())
            .await
            .unwrap();
    }
    gate.release.notify_one();
    drop(sent);
    for (id, physical, offset) in [("first", "offset-first", 71), ("second", "offset-second", 72)] {
        let (actual_id, receipt, failed) = tokio::time::timeout(Duration::from_secs(3), outcomes.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual_id, id);
        assert_eq!(failed, shutdown_before_ack);
        if shutdown_before_ack {
            assert!(receipt.is_none());
        } else {
            let receipt = receipt.unwrap();
            assert_eq!(receipt.msg_id.as_deref(), Some(id));
            assert_eq!(receipt.offset_msg_id.as_deref(), Some(physical));
            assert_eq!(receipt.queue_offset, offset);
        }
    }
    assert!(tokio::time::timeout(Duration::from_secs(3), outcomes.recv())
        .await
        .unwrap()
        .is_none());
    if !shutdown_before_ack {
        accumulator.shutdown_async().await;
    }
    assert_eq!(fixture.processor.primary_sends.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

fn queue_ack(fixture: &TargetedRouteFixture, ids: &str, offset: i64) {
    let mut ack = RemotingCommand::create_success_response_command_with_header(SendMessageResponseHeader::new(
        ids.into(),
        2,
        offset,
        None,
        None,
        None,
    ));
    ack.try_make_custom_header_to_net().unwrap();
    fixture.processor.primary_responses.lock().unwrap().push_back(ack);
}

#[tokio::test]
async fn auto_batch_sends_single_at_body_limit_with_ordinary_request() {
    use rocketmq_protocol::code::request_code::RequestCode;
    for automatic in [false, true] {
        let fixture = TargetedRouteFixture::start().await;
        let producer = batch_producer(&fixture, automatic, 256, 30_000, 1024);
        let queue = MessageQueue::from_parts("targeted-topic", "broker-a", 2);
        let body = bytes::Bytes::from(vec![b'b'; 256]);
        let mut msg = Message::builder()
            .topic("targeted-topic")
            .body(body.clone())
            .build_unchecked();
        msg.put_user_property("origin".into(), "boundary".into()).unwrap();
        msg.put_property(
            MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
            "member".into(),
        );
        queue_ack(&fixture, "offset-direct", 71);
        let receipt = tokio::time::timeout(Duration::from_secs(3), producer.send_to_queue(msg, queue))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(receipt.msg_id.as_deref(), Some("member"));
        assert_eq!(receipt.offset_msg_id.as_deref(), Some("offset-direct"));
        {
            let sent = fixture.processor.send_requests.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert!(matches!(
                RequestCode::from(sent[0].code()),
                RequestCode::SendMessage | RequestCode::SendMessageV2
            ));
            assert_eq!(sent[0].body().unwrap(), &body);
        }
        producer.produce_accumulator().unwrap().shutdown_async().await;
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn auto_batch_splits_by_compact_property_bytes_and_keeps_individual_receipts() {
    use rocketmq_protocol::code::request_code::RequestCode;
    use rocketmq_protocol::common::message::message_decoder::encoded_message_len;
    use rocketmq_protocol::message::batch_codec::decode_batch_members;
    let fixture = TargetedRouteFixture::start().await;
    let ids = ["id-0", "id-1", "id-2", "id-3"];
    let members = ids.map(|id| {
        let mut msg = member(id);
        msg.put_user_property("origin".into(), "v".repeat(90).into()).unwrap();
        msg
    });
    let len = encoded_message_len(&members[0]).unwrap();
    let limit = (2 * len + 1) as u32;
    let producer = batch_producer(&fixture, true, limit, 100, 1024);
    let queue = MessageQueue::from_parts("targeted-topic", "broker-a", 2);
    let explicit = producer
        .send_batch_to_queue(members.to_vec(), queue.clone())
        .await
        .unwrap_err();
    assert_eq!(
        client_exception(&explicit).response_code(),
        ResponseCode::MessageIllegal as i32,
        "{explicit:?}"
    );
    assert!(
        client_exception(&explicit)
            .error_message()
            .unwrap()
            .contains("body size"),
        "{explicit:?}"
    );
    queue_ack(&fixture, "phys-0,phys-1", 71);
    queue_ack(&fixture, "phys-2,phys-3", 73);
    let sends = members
        .into_iter()
        .map(|msg| producer.send_to_queue(msg, queue.clone()));
    let receipts = tokio::time::timeout(Duration::from_secs(3), futures::future::join_all(sends))
        .await
        .unwrap();
    for (i, receipt) in receipts.into_iter().enumerate() {
        let receipt = receipt.unwrap().unwrap();
        assert_eq!(receipt.msg_id.as_deref(), Some(ids[i]));
        assert_eq!(receipt.offset_msg_id.unwrap().as_str(), format!("phys-{i}"));
        assert_eq!(receipt.queue_offset, 71 + i as u64);
    }
    {
        let sent = fixture.processor.send_requests.lock().unwrap();
        assert_eq!(sent.len(), 2);
        for (i, request) in sent.iter().enumerate() {
            assert_eq!(request.code(), RequestCode::SendBatchMessage.to_i32());
            let body = request.body().unwrap();
            assert_eq!(body.len(), 2 * len);
            let children = decode_batch_members(body).collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(children.len(), 2);
            for (j, child) in children.iter().enumerate() {
                assert_eq!(
                    child
                        .properties
                        .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
                    Some(ids[2 * i + j])
                );
                assert_eq!(child.properties.get("origin").unwrap().len(), 90);
            }
        }
    }
    producer.produce_accumulator().unwrap().shutdown_async().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn auto_batch_keeps_aggregated_keys_within_a_storable_envelope() {
    use rocketmq_protocol::message::batch_codec::decode_batch_members;
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header_v2::SendMessageRequestHeaderV2;
    let fixture = TargetedRouteFixture::start().await;
    let producer = batch_producer(&fixture, true, 256 * 1024, 100, 1024);
    let queue = MessageQueue::from_parts("targeted-topic", "broker-a", 2);
    let ids = ["id-0", "id-1", "id-2", "id-3", "id-4", "id-5"];
    let keys = ids.map(|id| format!("{id}{}", "x".repeat(12_000)));
    let make = |i: usize| {
        let mut msg = member(ids[i]);
        msg.set_keys(keys[i].as_str().into());
        msg.set_tags("orders".into());
        msg
    };
    for (offset, physical) in [(0, "p0,p1"), (2, "p2,p3"), (4, "p4,p5")] {
        queue_ack(&fixture, physical, offset);
    }
    let sends = (0..ids.len()).map(|i| producer.send_to_queue(make(i), queue.clone()));
    let outcomes = tokio::time::timeout(Duration::from_secs(3), futures::future::join_all(sends))
        .await
        .unwrap();
    for (i, outcome) in outcomes.into_iter().enumerate() {
        let receipt = outcome.unwrap().unwrap();
        assert_eq!(receipt.msg_id.as_deref(), Some(ids[i]));
        assert_eq!(receipt.queue_offset, i as u64);
        assert_eq!(receipt.offset_msg_id.unwrap(), format!("p{i}"));
    }
    {
        let sent = fixture.processor.send_requests.lock().unwrap();
        assert_eq!(sent.len(), 3);
        for (i, rpc) in sent.iter().enumerate() {
            let header = rpc
                .decode_command_custom_header::<SendMessageRequestHeaderV2>()
                .unwrap();
            let header = header.into_send_message_request_header_v1();
            let raw = header.properties.unwrap();
            assert!(raw.len() <= i16::MAX as usize);
            let props = rocketmq_model::message::Properties::from_frame(raw).unwrap();
            assert_eq!(props.get("TAGS"), Some("orders"));
            assert_eq!(
                props.get("KEYS").unwrap(),
                format!("{} {}", keys[2 * i], keys[2 * i + 1])
            );
            let children = decode_batch_members(rpc.body().unwrap())
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(children.len(), 2);
            for (j, child) in children.iter().enumerate() {
                assert_eq!(child.properties.get("KEYS"), Some(keys[2 * i + j].as_str()));
                assert_eq!(child.properties.get("UNIQ_KEY"), Some(ids[2 * i + j]));
            }
        }
    }
    producer.produce_accumulator().unwrap().shutdown_async().await;
    fixture.shutdown().await;
}
