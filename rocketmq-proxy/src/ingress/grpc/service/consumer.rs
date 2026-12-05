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

use std::time::Duration;

// Consumer gRPC ingress planning.

use rocketmq_proxy_core::AckMessagePlan;
use rocketmq_proxy_core::AckMessageRequest;
use rocketmq_proxy_core::ChangeInvisibleDurationPlan;
use rocketmq_proxy_core::ChangeInvisibleDurationRequest;
use rocketmq_proxy_core::ClientSessionRegistry;
use rocketmq_proxy_core::ClientSettingsSnapshot;
use rocketmq_proxy_core::ForwardMessageToDeadLetterQueuePlan;
use rocketmq_proxy_core::ForwardMessageToDeadLetterQueueRequest;
use rocketmq_proxy_core::ProxyContextWithPrincipal;
use rocketmq_proxy_core::ProxyResult;
use rocketmq_proxy_core::ReceiptHandleRegistration;
use rocketmq_proxy_core::ReceiveMessagePlan;
use rocketmq_proxy_core::ReceiveMessageRequest;
use rocketmq_proxy_core::SessionConfig;

const POP_RECEIPT_HANDLE_PROPERTY: &str = "POP_CK";

pub fn effective_receive_request<C, P>(
    sessions: &ClientSessionRegistry<C>,
    session_config: &SessionConfig,
    context: &ProxyContextWithPrincipal<P>,
    mut request: ReceiveMessageRequest,
) -> ProxyResult<ReceiveMessageRequest> {
    if let Some(client_id) = context.client_id() {
        if let Some(settings) = sessions.settings_for_client(client_id) {
            apply_receive_settings(&mut request, &settings);
        }
    }

    request.long_polling_timeout = clamp_duration(
        request.long_polling_timeout,
        session_config.min_long_polling_timeout(),
        session_config.max_long_polling_timeout(),
    );
    if let Some(deadline) = context.deadline() {
        request.long_polling_timeout = request.long_polling_timeout.min(deadline);
    }
    Ok(request)
}

pub fn apply_receive_settings(request: &mut ReceiveMessageRequest, settings: &ClientSettingsSnapshot) {
    let Some(subscription) = settings.subscription.as_ref() else {
        return;
    };
    if let Some(receive_batch_size) = subscription.receive_batch_size {
        request.batch_size = request.batch_size.min(receive_batch_size.max(1));
    }
    request.target.fifo |= subscription.fifo;
}

pub fn track_received_receipt_handles<C, P>(
    sessions: &ClientSessionRegistry<C>,
    session_config: &SessionConfig,
    context: &ProxyContextWithPrincipal<P>,
    request: &ReceiveMessageRequest,
    plan: &ReceiveMessagePlan,
) {
    if !(session_config.auto_renew_enabled && request.auto_renew) {
        return;
    }
    let Some(client_id) = context.client_id() else {
        return;
    };
    let retry_backoff = sessions
        .settings_for_client(client_id)
        .and_then(|settings| settings.retry_backoff)
        .unwrap_or_default();

    for message in &plan.messages {
        let Some(receipt_handle) = message.message.property(POP_RECEIPT_HANDLE_PROPERTY).map(str::to_owned) else {
            continue;
        };
        sessions.track_receipt_handle(ReceiptHandleRegistration {
            client_id: client_id.to_owned(),
            group: request.group.clone(),
            topic: request.target.topic.clone(),
            message_id: super::super::adapter::received_public_message_id(&message.message).to_owned(),
            receipt_handle,
            invisible_duration: message.invisible_duration,
            delivery_attempt: message.message.reconsume_times().saturating_add(1),
            retry_backoff: retry_backoff.clone(),
        });
    }
}

pub fn reconcile_ack_result<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &AckMessageRequest,
    plan: &AckMessagePlan,
) {
    let Some(client_id) = context.client_id() else {
        return;
    };
    for entry in &plan.entries {
        if entry.status.is_ok() {
            let _ = sessions.remove_receipt_handle_matching(
                client_id,
                &request.group,
                &request.topic,
                entry.message_id.as_str(),
                entry.receipt_handle.as_str(),
            );
        }
    }
}

/// Stops renewing the receipt of a message that was forwarded to the dead-letter queue.
///
/// The forward acknowledges the message. A later renewal would give it a new checkpoint on the
/// Broker, which revives it after the new invisible time.
pub fn reconcile_forward_result<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &ForwardMessageToDeadLetterQueueRequest,
    plan: &ForwardMessageToDeadLetterQueuePlan,
) {
    let Some(client_id) = context.client_id() else {
        return;
    };
    if plan.status.is_ok() {
        let _ = sessions.remove_receipt_handle_matching(
            client_id,
            &request.group,
            &request.topic,
            request.message_id.as_str(),
            request.receipt_handle.as_str(),
        );
    }
}

pub fn reconcile_change_invisible_result<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &ChangeInvisibleDurationRequest,
    plan: &ChangeInvisibleDurationPlan,
) {
    let Some(client_id) = context.client_id() else {
        return;
    };
    if !plan.status.is_ok() {
        return;
    }
    let _ = sessions.update_receipt_handle_matching(
        client_id,
        &request.group,
        &request.topic,
        request.message_id.as_str(),
        request.receipt_handle.as_str(),
        plan.receipt_handle.as_str(),
        request.invisible_duration,
    );
}

pub fn clamp_duration(duration: Duration, minimum: Duration, maximum: Duration) -> Duration {
    duration.max(minimum).min(maximum)
}
