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
    let mut producer = DefaultMQProducer::builder(fixture.runtime.clone())
        .producer_group("cancelled-batch-producer")
        .auto_batch(true)
        .batch_max_delay_ms(30_000)
        .batch_max_bytes(5)
        .build();
    producer.set_send_message_with_vip_channel(false);
    producer.init_produce_accumulator();
    let core = producer.default_mqproducer_impl.as_ref().unwrap();
    core.store_state(ProducerState::Running, Ordering::SeqCst);
    core.set_service_state(ServiceState::Running);
    core.bind_client_instance(&fixture.instance).unwrap();
    producer.produce_accumulator().unwrap().start().unwrap();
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
