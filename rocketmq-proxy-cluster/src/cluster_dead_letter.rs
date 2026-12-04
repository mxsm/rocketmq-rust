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

pub(super) fn remaining_timeout_ms(deadline: tokio::time::Instant, original_ms: u64) -> ProxyResult<u64> {
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis();
    if remaining == 0 {
        return Err(canonical::timed_out("forward_message_to_dead_letter_queue", original_ms).into());
    }
    Ok(remaining.min(u128::from(original_ms)) as u64)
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
