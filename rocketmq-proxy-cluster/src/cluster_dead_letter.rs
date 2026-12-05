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

/// A negative delay level makes the Broker move a sent-back message to the dead-letter queue,
/// whatever its reconsume count.
pub(super) const DEAD_LETTER_DELAY_LEVEL: i32 = -1;

pub(super) const FORWARD_OPERATION: &str = "forward_message_to_dead_letter_queue";
const MOVE_UNDECODABLE_OPERATION: &str = "move_undecodable_pop_message_to_dead_letter_queue";

pub(super) fn remaining_timeout_ms(
    operation: &'static str,
    deadline: tokio::time::Instant,
    original_ms: u64,
) -> ProxyResult<u64> {
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis();
    if remaining == 0 {
        return Err(canonical::timed_out(operation, original_ms).into());
    }
    Ok(remaining.min(u128::from(original_ms)) as u64)
}

/// Moves a popped record that could not be decoded to the dead-letter queue of the receiving
/// group, then acknowledges it.
///
/// Decoding it again can never succeed, and the Broker revives an unacknowledged record after
/// every invisible time, so it would otherwise come back forever. The record is sent back by its
/// CommitLog offset, which the Broker reads without decompressing it, to the Broker it was popped
/// from. If either step fails or `remaining` runs out, the record stays unacknowledged and is
/// offered again after the invisible time.
pub(super) async fn dead_letter_undecodable(
    client: &dyn ClusterClientIo,
    config: &ClusterConfig,
    broker: &BrokerTarget,
    request: &ReceiveMessageRequest,
    record: &StoredMessage,
    remaining: Option<Duration>,
) {
    let group = request.group.to_cheetah_string();
    match send_undecodable_to_dead_letter_queue(client, config, broker, request, &group, record, remaining).await {
        Ok(ack) => tracing::warn!(
            group = %group,
            broker = %broker.broker_name,
            topic = %record.topic,
            queue_id = record.meta.queue_id,
            queue_offset = record.meta.queue_offset,
            commit_log_offset = record.meta.commit_log_offset,
            ack = %ack,
            "moved an undecodable POP message to the dead-letter queue"
        ),
        Err(error) => tracing::warn!(
            group = %group,
            broker = %broker.broker_name,
            topic = %record.topic,
            queue_id = record.meta.queue_id,
            queue_offset = record.meta.queue_offset,
            commit_log_offset = record.meta.commit_log_offset,
            error = %error,
            "could not move an undecodable POP message to the dead-letter queue; it is offered again after the \
             invisible time"
        ),
    }
}

async fn send_undecodable_to_dead_letter_queue(
    client: &dyn ClusterClientIo,
    config: &ClusterConfig,
    broker: &BrokerTarget,
    request: &ReceiveMessageRequest,
    group: &CheetahString,
    record: &StoredMessage,
    remaining: Option<Duration>,
) -> ProxyResult<AckResult> {
    if remaining.is_some_and(|remaining| remaining.is_zero()) {
        return Err(canonical::timed_out(MOVE_UNDECODABLE_OPERATION, 0).into());
    }
    let timeout_ms = effective_request_timeout_ms(config.mq_client_api_timeout_ms, remaining);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let receipt = record
        .property(MessageConst::PROPERTY_POP_CK)
        .ok_or_else(|| ProxyError::invalid_receipt_handle("undecodable POP message has no receipt"))?;
    let parsed = parse_receipt_handle(
        receipt,
        request.target.topic.to_cheetah_string().as_str(),
        group.as_str(),
    )?;
    client
        .consumer_send_message_back(
            broker.broker_addr.as_str(),
            Some(broker.broker_name.as_str()),
            record,
            group.as_str(),
            DEAD_LETTER_DELAY_LEVEL,
            remaining_timeout_ms(MOVE_UNDECODABLE_OPERATION, deadline, timeout_ms)?,
            // The reconsume limit does not apply to a negative delay level.
            0,
        )
        .await?;
    Ok(client
        .ack_message(
            &broker.broker_addr,
            ack_request_header(group.clone(), &parsed, None),
            remaining_timeout_ms(MOVE_UNDECODABLE_OPERATION, deadline, timeout_ms)?,
        )
        .await?)
}

/// Acknowledges a message that was just forwarded to the dead-letter queue.
///
/// Without the acknowledgement the Broker revives the message after the invisible time, and it is
/// forwarded again, adding one more copy to the dead-letter queue each time. As in the Java Proxy,
/// the forward still reports the send-back result: the copy is already written, so a failed
/// acknowledgement is only logged.
pub(super) async fn acknowledge_forwarded(
    client: &dyn ClusterClientIo,
    broker_addr: &CheetahString,
    request: &ForwardMessageToDeadLetterQueueRequest,
    parsed: &ParsedReceiptHandle,
    deadline: tokio::time::Instant,
    timeout_ms: u64,
) {
    let result = async {
        let header = ack_request_header(
            request.group.to_cheetah_string(),
            parsed,
            request.lite_topic.as_deref().map(CheetahString::from_slice),
        );
        let timeout_ms = remaining_timeout_ms(FORWARD_OPERATION, deadline, timeout_ms)?;
        Ok::<_, ProxyError>(client.ack_message(broker_addr, header, timeout_ms).await?)
    }
    .await;
    let failure = match result {
        Ok(ack) if ack.status() == AckStatus::Ok => return,
        Ok(ack) => ack.to_string(),
        Err(error) => error.to_string(),
    };
    tracing::warn!(
        group = %request.group.to_cheetah_string(),
        topic = %parsed.topic,
        queue_id = parsed.queue_id,
        queue_offset = parsed.queue_offset,
        error = %failure,
        "could not acknowledge a message forwarded to the dead-letter queue; it is forwarded again after the \
         invisible time"
    );
}

pub(super) async fn read_original_message(
    client: &dyn ClusterClientIo,
    broker_addr: &CheetahString,
    broker_name: &CheetahString,
    request: &ForwardMessageToDeadLetterQueueRequest,
    parsed: &ParsedReceiptHandle,
    timeout_ms: u64,
) -> ProxyResult<StoredMessage> {
    let source = rocketmq_proxy_core::receipt_source::ReceiptSource::new(
        MessageQueue::from_parts(parsed.topic.clone(), broker_name.clone(), parsed.queue_id),
        parsed.queue_offset,
        &request.message_id,
    )?;
    let header = source.pull_header(request.group.to_cheetah_string());
    let pulled = client
        .pull_response_from_broker(broker_addr.as_str(), header, timeout_ms)
        .await?;
    if pulled.pull_status() != PullStatus::Found {
        return Err(ProxyError::invalid_receipt_handle(
            "receipt source message was not observed",
        ));
    }
    let mut message = source.resolve(pulled.into_messages().unwrap_or_default())?;
    message.meta.reconsume_times = request.delivery_attempt.saturating_sub(1);
    Ok(message)
}
