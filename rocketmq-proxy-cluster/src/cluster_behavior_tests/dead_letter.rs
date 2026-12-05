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

const CLIENT_ID: &str = "0123456789ABCDEF0123456789ABCDEF";
const BROKER_ID: &str = "7F00000100002A9F000000000000007B";

fn request(message_id: &str) -> ForwardMessageToDeadLetterQueueRequest {
    ForwardMessageToDeadLetterQueueRequest {
        group: ResourceIdentity::new("", "GroupA"),
        topic: ResourceIdentity::new("", "TopicA"),
        receipt_handle: ExtraInfoUtil::build_extra_info_with_offset(0, 1, 30_000, 0, "TopicA", "broker-a", 0, 7),
        message_id: message_id.to_owned(),
        delivery_attempt: 2,
        max_delivery_attempts: 3,
        lite_topic: None,
    }
}

fn original_message() -> StoredMessage {
    let mut message = found_message(123, b"original-body");
    message.meta.queue_offset = 7;
    message
        .properties
        .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, CLIENT_ID)
        .unwrap();
    message
}

fn client_with_message(message: Option<StoredMessage>) -> Arc<ScriptedClientIo> {
    let client = Arc::new(ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new()))));
    let status = if message.is_some() {
        PullStatus::Found
    } else {
        PullStatus::NoNewMsg
    };
    client.push_pull(PullResponse::new(status, 8, 0, 8, message.map(|message| vec![message])));
    client.send_backs.lock().unwrap().push_back(Ok(()));
    client.push_ack(AckResult::default());
    client
}

async fn forward(
    client: &Arc<ScriptedClientIo>,
    request: ForwardMessageToDeadLetterQueueRequest,
) -> ProxyResult<ForwardMessageToDeadLetterQueuePlan> {
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    forward_message_to_dead_letter_queue_inner(&ClusterConfig::default(), &mut state, request, None).await
}

#[tokio::test]
async fn public_receive_id_is_resolved_from_the_exact_receipt_message_before_explicit_dlq() {
    for requested_id in [CLIENT_ID, BROKER_ID] {
        let client = client_with_message(Some(original_message()));
        let mut state = ClusterWorkerState::new();
        state.client = Some(client.clone());
        forward_message_to_dead_letter_queue_inner(&ClusterConfig::default(), &mut state, request(requested_id), None)
            .await
            .expect("public and legacy IDs must refer to the same exact receipt source");
        assert_eq!(client.pull_calls.load(Ordering::Acquire), 1);
        let pulls = client.pull_requests.lock().unwrap();
        let header = &pulls[0].0;
        assert_eq!(header.topic.as_str(), "TopicA");
        assert_eq!(header.consumer_group.as_str(), "GroupA");
        assert_eq!((header.queue_id, header.queue_offset, header.max_msg_nums), (0, 7, 1));
        assert_eq!(
            header.sys_flag & 1,
            0,
            "the identity read cannot commit a consumer offset"
        );
        let sent = client.send_back_messages.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0.offset_msg_id().as_str(), BROKER_ID);
        assert_eq!(sent[0].0.meta.commit_log_offset, 123);
        assert_eq!(sent[0].0.meta.queue_offset, 7);
        assert!(
            sent[0].1 <= pulls[0].1,
            "the extra read cannot reset the shared deadline"
        );
    }
}

#[tokio::test]
async fn missing_or_foreign_receipt_source_never_writes_a_dead_letter_message() {
    let original = original_message();
    let mut wrong_topic = original.clone();
    wrong_topic.topic = "OtherTopic".into();
    let mut wrong_queue = original.clone();
    wrong_queue.meta.queue_id = 1;
    let mut wrong_offset = original.clone();
    wrong_offset.meta.queue_offset = 8;
    let mut wrong_identity = original.clone();
    wrong_identity
        .properties
        .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "other-client-id")
        .unwrap();
    let mut wrong_storage_identity = original.clone();
    wrong_storage_identity.meta.commit_log_offset = -1;
    for message in [
        None,
        Some(wrong_topic),
        Some(wrong_queue),
        Some(wrong_offset),
        Some(wrong_identity),
        Some(wrong_storage_identity),
    ] {
        let client = client_with_message(message);
        let mut state = ClusterWorkerState::new();
        state.client = Some(client.clone());
        assert!(forward_message_to_dead_letter_queue_inner(
            &ClusterConfig::default(),
            &mut state,
            request(CLIENT_ID),
            None
        )
        .await
        .is_err());
        assert_eq!(client.pull_calls.load(Ordering::Acquire), 1);
        assert!(client.send_back_messages.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn receipt_source_read_cannot_extend_the_original_deadline_or_start_a_late_write() {
    let mut scripted = ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new())));
    scripted.pull_delay = Some(Duration::from_millis(100));
    scripted.push_pull(PullResponse::new(PullStatus::Found, 8, 0, 8, vec![original_message()]));
    scripted.send_backs.lock().unwrap().push_back(Ok(()));
    let client = Arc::new(scripted);
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    assert!(forward_message_to_dead_letter_queue_inner(
        &ClusterConfig::default(),
        &mut state,
        request(CLIENT_ID),
        Some(Duration::from_millis(100)),
    )
    .await
    .is_err());
    assert_eq!(client.pull_calls.load(Ordering::Acquire), 1);
    assert!(client.send_back_messages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_forwarded_message_is_acknowledged_with_its_receipt() {
    let client = client_with_message(Some(original_message()));
    let plan = forward(&client, request(CLIENT_ID)).await.expect("forward");
    assert!(plan.status.is_ok());
    {
        let events = client.events.lock().unwrap();
        assert_eq!(
            events[events.len() - 2..],
            ["client.send-back", "client.ack"],
            "without the acknowledgement the Broker revives the message and it is forwarded again"
        );
    }
    let acks = client.ack_requests.lock().unwrap();
    assert_eq!(acks.len(), 1);
    let (broker_addr, ack) = &acks[0];
    assert_eq!(broker_addr.as_str(), "127.0.0.1:10911");
    assert_eq!(ack.consumer_group.as_str(), "GroupA");
    assert_eq!((ack.topic.as_str(), ack.queue_id, ack.offset), ("TopicA", 0, 7));
    assert_eq!(ack.extra_info.as_str(), request(CLIENT_ID).receipt_handle);
    assert!(ack.lite_topic.is_none());
}

#[tokio::test]
async fn a_forwarded_lite_message_is_acknowledged_with_its_lite_topic() {
    let mut message = original_message();
    message.topic = "LiteTopicA".into();
    let client = client_with_message(Some(message));
    let mut request = request(CLIENT_ID);
    request.lite_topic = Some("LiteTopicA".to_owned());
    forward(&client, request).await.expect("forward");
    let acks = client.ack_requests.lock().unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].1.lite_topic.as_deref(), Some("LiteTopicA"));
}

#[tokio::test]
async fn a_failed_acknowledgement_does_not_fail_the_forward() {
    let client = Arc::new(ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new()))));
    client.push_pull(PullResponse::new(PullStatus::Found, 8, 0, 8, vec![original_message()]));
    client.send_backs.lock().unwrap().push_back(Ok(()));
    client.push_ack_error("ack rejected");

    let plan = forward(&client, request(CLIENT_ID))
        .await
        .expect("the dead-letter copy is already written");
    assert!(plan.status.is_ok());
    assert_eq!(client.ack_calls.load(Ordering::Acquire), 1);
}

const POP_BROKER_ADDR: &str = "127.0.0.1:10911";

fn receipt(queue_offset: i64) -> String {
    ExtraInfoUtil::build_extra_info_with_offset(7, 1, 30_000, 0, "TopicA", "broker-a", 0, queue_offset)
}

fn receive_request() -> ReceiveMessageRequest {
    ReceiveMessageRequest {
        group: ResourceIdentity::new("", "GroupA"),
        target: ReceiveTarget {
            topic: ResourceIdentity::new("", "TopicA"),
            queue_id: 0,
            broker_name: Some("broker-a".to_owned()),
            broker_addr: Some(POP_BROKER_ADDR.to_owned()),
            fifo: false,
        },
        filter_expression: filter_expression(),
        batch_size: 16,
        invisible_duration: Duration::from_secs(30),
        auto_renew: false,
        long_polling_timeout: Duration::from_millis(50),
        attempt_id: None,
    }
}

/// A POP result that delivers queue offset 7 and could not decode the record at offset 8. As the
/// client returns it, that record has its store metadata and its own receipt but no body.
fn client_popping_an_undecodable_record() -> Arc<ScriptedClientIo> {
    let popped = |queue_offset: i64, commit_log_offset: i64| {
        let mut message = found_message(commit_log_offset, b"delivered");
        message.meta.queue_offset = queue_offset;
        message
            .properties
            .set(MessageConst::PROPERTY_POP_CK, receipt(queue_offset).as_str())
            .unwrap();
        message
    };
    let mut undecodable = popped(8, 456);
    undecodable.body = None;
    let client = Arc::new(ScriptedClientIo::new(Arc::new(Mutex::new(Vec::new()))));
    client.push_pop(PopResult {
        msg_found_list: Some(vec![popped(7, 123)]),
        pop_status: PopStatus::Found,
        pop_time: 1,
        invisible_time: 30_000,
        rest_num: 0,
        undecodable: Some(undecodable),
    });
    client
}

async fn receive(client: &Arc<ScriptedClientIo>, deadline: Option<Duration>) -> Vec<i64> {
    let mut state = ClusterWorkerState::new();
    state.client = Some(client.clone());
    let plan = receive_message_inner(&ClusterConfig::default(), &mut state, receive_request(), deadline)
        .await
        .expect("an undecodable record must not fail the receive");
    assert!(plan.status.is_ok());
    plan.messages
        .iter()
        .map(|received| received.message.queue_offset())
        .collect()
}

#[tokio::test]
async fn an_undecodable_pop_record_is_moved_to_the_dead_letter_queue_and_acknowledged() {
    let client = client_popping_an_undecodable_record();
    client.send_backs.lock().unwrap().push_back(Ok(()));
    client.push_ack(AckResult::default());

    assert_eq!(
        receive(&client, None).await,
        [7],
        "the decodable message is still delivered"
    );
    assert_eq!(
        *client.events.lock().unwrap(),
        ["client.pop", "client.send-back", "client.ack"]
    );
    let sent = client.send_back_messages.lock().unwrap();
    assert_eq!(
        sent[0].0.meta.commit_log_offset, 456,
        "the Broker reads the record by its CommitLog offset"
    );
    assert_eq!(
        client.send_back_targets.lock().unwrap()[0],
        (
            POP_BROKER_ADDR.to_owned(),
            Some("broker-a".to_owned()),
            "GroupA".to_owned(),
            -1
        ),
        "a negative delay level sends it to the group's dead-letter queue on the Broker it was popped from"
    );
    let acks = client.ack_requests.lock().unwrap();
    let (broker_addr, ack) = &acks[0];
    assert_eq!(broker_addr.as_str(), POP_BROKER_ADDR);
    assert_eq!(ack.consumer_group.as_str(), "GroupA");
    assert_eq!((ack.topic.as_str(), ack.queue_id, ack.offset), ("TopicA", 0, 8));
    assert_eq!(ack.extra_info.as_str(), receipt(8));
}

#[tokio::test]
async fn an_undecodable_pop_record_stays_unacknowledged_when_the_dead_letter_send_fails() {
    let client = client_popping_an_undecodable_record();
    client
        .send_backs
        .lock()
        .unwrap()
        .push_back(Err(canonical::argument("send-back rejected".to_owned())));

    assert_eq!(receive(&client, None).await, [7]);
    assert_eq!(
        *client.events.lock().unwrap(),
        ["client.pop", "client.send-back"],
        "without a dead-letter copy the record must be offered again, not acknowledged"
    );
}

#[tokio::test]
async fn an_undecodable_pop_record_is_left_alone_once_the_receive_deadline_has_passed() {
    let client = client_popping_an_undecodable_record();

    assert_eq!(receive(&client, Some(Duration::ZERO)).await, [7]);
    assert_eq!(*client.events.lock().unwrap(), ["client.pop"]);
}
