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

use std::collections::BTreeSet;
use std::time::Duration;

// Consumer gRPC ingress planning.

use cheetah_string::CheetahString;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_protocol::protocol::filter::filter_api::FilterAPI;
use rocketmq_proxy_core::AckMessageEntry;
use rocketmq_proxy_core::AckMessagePlan;
use rocketmq_proxy_core::AckMessageRequest;
use rocketmq_proxy_core::ChangeInvisibleDurationRequest;
use rocketmq_proxy_core::ClientSessionRegistry;
use rocketmq_proxy_core::ClientSettingsSnapshot;
use rocketmq_proxy_core::ConsumerFilterExpression;
use rocketmq_proxy_core::ForwardMessageToDeadLetterQueueRequest;
use rocketmq_proxy_core::ProxyContextWithPrincipal;
use rocketmq_proxy_core::ProxyMessageExt;
use rocketmq_proxy_core::ProxyResult;
use rocketmq_proxy_core::ReceiptHandleRegistration;
use rocketmq_proxy_core::ReceiveMessagePlan;
use rocketmq_proxy_core::ReceiveMessageRequest;
use rocketmq_proxy_core::ResourceIdentity;
use rocketmq_proxy_core::SessionConfig;

const POP_RECEIPT_HANDLE_PROPERTY: &str = "POP_CK";
const LITE_TOPIC_PROPERTY: &str = "__LITE_TOPIC";

/// The tags a consumer subscribed to.
///
/// The Broker compares the hash codes of tags only, so a message whose tag has the same hash code as a
/// subscribed one reaches the Proxy. A gRPC client does not check tags itself.
pub struct SubscribedTags(BTreeSet<CheetahString>);

impl SubscribedTags {
    /// Returns `None` when the filter is not a tag filter or takes every message.
    pub fn new(filter: &ConsumerFilterExpression) -> Option<Self> {
        if !ExpressionType::is_tag_type(Some(&filter.expression_type)) {
            return None;
        }
        let expression = CheetahString::from_slice(&filter.expression);
        let subscription = FilterAPI::build_subscription_data(&CheetahString::empty(), &expression).ok()?;
        (!subscription.tags_set.is_empty()).then_some(Self(subscription.tags_set))
    }

    pub fn contain(&self, message: &ProxyMessageExt) -> bool {
        message.properties().tags().is_some_and(|tag| self.0.contains(tag))
    }

    /// Removes untagged messages and messages whose tags are not subscribed.
    /// Returns an acknowledgement entry for each removed message that has a
    /// `POP_CK` receipt handle. The caller sends the acknowledgements.
    pub fn take_others(&self, plan: &mut ReceiveMessagePlan) -> Vec<AckMessageEntry> {
        let mut others = Vec::new();
        plan.messages.retain(|received| {
            let message = &received.message;
            let subscribed = self.contain(message);
            if !subscribed {
                others.extend(
                    message
                        .property(POP_RECEIPT_HANDLE_PROPERTY)
                        .map(|receipt_handle| AckMessageEntry {
                            message_id: message.msg_id().to_owned(),
                            receipt_handle: receipt_handle.to_owned(),
                            lite_topic: message.property(LITE_TOPIC_PROPERTY).map(ToOwned::to_owned),
                        }),
                );
            }
            subscribed
        });
        others
    }
}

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

// A client settles a message with the handle it received, but each auto-renewal moves the message
// to a new checkpoint on the Broker and acknowledges the old one. Like the Java Proxy's
// `removeReceiptHandle`, the functions below stop tracking the receipt before the Broker call,
// whatever its result, and send the latest handle instead of the client's.

/// Returns the ack request to send to the Broker and stops renewing the receipts it settles.
pub fn take_ack_receipt_handles<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &AckMessageRequest,
) -> AckMessageRequest {
    let mut broker_request = request.clone();
    for entry in &mut broker_request.entries {
        if let Some(latest) = take_latest_receipt_handle(
            sessions,
            context,
            &request.group,
            &request.topic,
            &entry.message_id,
            &entry.receipt_handle,
        ) {
            entry.receipt_handle = latest;
        }
    }
    broker_request
}

/// Puts the handles the client sent back into the ack results.
///
/// The providers answer entries in request order with the handles the Broker saw, which
/// [`take_ack_receipt_handles`] may have replaced.
pub fn restore_ack_receipt_handles(client_request: &AckMessageRequest, plan: &mut AckMessagePlan) {
    for (result, entry) in plan.entries.iter_mut().zip(&client_request.entries) {
        if result.message_id == entry.message_id {
            result.receipt_handle.clone_from(&entry.receipt_handle);
        }
    }
}

/// Returns the forward request to send to the Broker and stops renewing the receipt.
///
/// The forward acknowledges the message. A later renewal would give it a new checkpoint, which
/// revives it after the new invisible time.
pub fn take_forward_receipt_handle<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &ForwardMessageToDeadLetterQueueRequest,
) -> ForwardMessageToDeadLetterQueueRequest {
    let mut broker_request = request.clone();
    if let Some(latest) = take_latest_receipt_handle(
        sessions,
        context,
        &request.group,
        &request.topic,
        &request.message_id,
        &request.receipt_handle,
    ) {
        broker_request.receipt_handle = latest;
    }
    broker_request
}

/// Returns the invisible-time change to send to the Broker and stops renewing the receipt.
///
/// The client takes over the invisible time. A push consumer nacks this way, and renewing past its
/// retry backoff would keep the message from being redelivered.
pub fn take_change_invisible_receipt_handle<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    request: &ChangeInvisibleDurationRequest,
) -> ChangeInvisibleDurationRequest {
    let mut broker_request = request.clone();
    if let Some(latest) = take_latest_receipt_handle(
        sessions,
        context,
        &request.group,
        &request.topic,
        &request.message_id,
        &request.receipt_handle,
    ) {
        broker_request.receipt_handle = latest;
    }
    broker_request
}

fn take_latest_receipt_handle<C, P>(
    sessions: &ClientSessionRegistry<C>,
    context: &ProxyContextWithPrincipal<P>,
    group: &ResourceIdentity,
    topic: &ResourceIdentity,
    message_id: &str,
    receipt_handle: &str,
) -> Option<String> {
    let client_id = context.client_id()?;
    sessions
        .remove_receipt_handle_matching(client_id, group, topic, message_id, receipt_handle)
        .map(|tracked| tracked.receipt_handle)
}

pub fn clamp_duration(duration: Duration, minimum: Duration, maximum: Duration) -> Duration {
    duration.max(minimum).min(maximum)
}
