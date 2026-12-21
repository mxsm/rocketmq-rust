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

use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::protocol::namespace_util::NamespaceUtil;
use rocketmq_runtime::common::time_utils::current_millis;

use crate::consumer::listener::consume_return_type::ConsumeReturnType;
use crate::hook::consume_message_context::ConsumeMessageContext;
use crate::hook::consume_message_hook::ConsumeMessageHook;
use crate::trace::trace_bean::TraceBean;
use crate::trace::trace_context::TraceContext;
use crate::trace::trace_dispatcher::ArcTraceDispatcher;
use crate::trace::trace_type::TraceType;

/// Collects trace data before and after message consumption.
///
/// Captures message metadata (topic, msgId, tags, keys), consumption timing, result status,
/// and consumer group information. Trace data is dispatched asynchronously to avoid blocking
/// the consumption flow. Thread-safe and suitable for use across multiple consumer threads
/// via `Arc<ConsumeMessageTraceHookImpl>`.
pub struct ConsumeMessageTraceHookImpl {
    trace_dispatcher: ArcTraceDispatcher,
}

impl ConsumeMessageTraceHookImpl {
    /// Creates a new trace hook using the provided dispatcher for batching and sending trace data.
    #[inline]
    pub fn new(trace_dispatcher: ArcTraceDispatcher) -> Self {
        Self { trace_dispatcher }
    }

    /// Extracts trace metadata from messages, respecting per-message trace switches.
    ///
    /// Messages with `PROPERTY_TRACE_SWITCH = "false"` are skipped. Returns `Some((beans,
    /// region_id))` if at least one message has tracing enabled, or `None` if all messages have
    /// tracing disabled.
    fn build_trace_beans(&self, messages: &[Arc<StoredMessage>]) -> Option<(Vec<TraceBean>, CheetahString)> {
        let mut beans = Vec::with_capacity(messages.len());
        let mut region_id = CheetahString::new();

        for msg_arc in messages {
            let msg = msg_arc.as_ref();

            if msg.properties.get(MessageConst::PROPERTY_TRACE_SWITCH) == Some("false") {
                continue;
            }
            if let Some(region) = msg.properties.get(MessageConst::PROPERTY_MSG_REGION) {
                region_id = CheetahString::from_slice(region);
            }
            let physical = CheetahString::from_slice(msg.offset_msg_id().as_str());
            let trace_bean = TraceBean {
                topic: Self::without_namespace(msg.topic()),
                msg_id: msg
                    .properties
                    .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                    .filter(|id| !id.is_empty())
                    .map(CheetahString::from_slice)
                    .unwrap_or_else(|| physical.clone()),
                offset_msg_id: physical,
                tags: msg.properties.tags().map(CheetahString::from_slice).unwrap_or_default(),
                keys: msg
                    .properties
                    .get(MessageConst::PROPERTY_KEYS)
                    .map(CheetahString::from_slice)
                    .unwrap_or_default(),
                store_host: CheetahString::new(),
                client_host: CheetahString::new(),
                store_time: msg.store_timestamp(),
                retry_times: msg.reconsume_times(),
                body_length: msg.store_size(),
                msg_type: None,
                transaction_state: None,
                transaction_id: None,
                from_transaction_check: false,
            };

            beans.push(trace_bean);
        }

        if beans.is_empty() {
            None
        } else {
            Some((beans, region_id))
        }
    }

    #[inline]
    fn without_namespace(name: &CheetahString) -> CheetahString {
        if name.as_str().contains(NamespaceUtil::NAMESPACE_SEPARATOR) {
            CheetahString::from_string(NamespaceUtil::without_namespace(name.as_str()))
        } else {
            name.clone()
        }
    }

    /// Parses the consumption return type from context properties.
    ///
    /// Returns the ordinal value of `ConsumeReturnType` (0=Success, 1=Timeout, 2=Exception,
    /// 3=ReturnNull, 4=Failed). Defaults to 0 (Success) if the property is missing or unrecognized.
    fn parse_context_code(&self, context: &ConsumeMessageContext) -> i32 {
        context
            .props
            .get(mix_all::CONSUME_CONTEXT_TYPE)
            .and_then(|type_str| match type_str.as_str() {
                "SUCCESS" => Some(ConsumeReturnType::Success),
                "TIME_OUT" | "TIMEOUT" => Some(ConsumeReturnType::TimeOut),
                "EXCEPTION" => Some(ConsumeReturnType::Exception),
                "RETURNNULL" | "RETURN_NULL" => Some(ConsumeReturnType::ReturnNull),
                "FAILED" => Some(ConsumeReturnType::Failed),
                _ => None,
            })
            .map(i32::from)
            .unwrap_or(0) // Default to Success if not found or invalid
    }

    #[inline]
    fn average_cost_time_millis(now_millis: u64, start_millis: u64, message_count: usize) -> i32 {
        if message_count == 0 {
            return 0;
        }

        let average = now_millis.saturating_sub(start_millis) / message_count as u64;
        i32::try_from(average).unwrap_or(i32::MAX)
    }
}

impl ConsumeMessageHook for ConsumeMessageTraceHookImpl {
    fn hook_name(&self) -> &'static str {
        "ConsumeMessageTraceHook"
    }

    /// Invoked before message consumption begins.
    ///
    /// Builds trace beans from messages (respecting per-message trace switches), creates a
    /// `SubBefore` trace context, and dispatches it asynchronously. Returns early if the
    /// message list is empty or all messages have tracing disabled. Logs warnings on dispatch
    /// failure but does not block.
    fn consume_message_before(&self, context: &mut ConsumeMessageContext) {
        // Early return: empty message list
        if context.msg_list.is_empty() {
            return;
        }

        // Build trace beans (filters messages with trace disabled)
        let Some((beans, region_id)) = self.build_trace_beans(context.msg_list) else {
            // All messages have trace disabled
            return;
        };

        // Create SubBefore trace context
        let trace_context = Arc::new(TraceContext {
            trace_type: Some(TraceType::SubBefore),
            time_stamp: current_millis(),
            region_id,
            region_name: CheetahString::new(),
            group_name: Self::without_namespace(&context.consumer_group),
            cost_time: 0,
            is_success: true,
            request_id:
                rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter::create_uniq_id_cheetah(
                ),
            context_code: 0,
            access_channel: None,
            trace_beans: Some(beans),
        });

        // Store trace_context in mq_trace_context for use in consume_message_after
        context.mq_trace_context = Some(trace_context.clone());

        // Dispatch trace context asynchronously (non-blocking)
        if !self.trace_dispatcher.append(trace_context.as_ref()) {
            tracing::warn!(
                "Failed to append SubBefore trace context for consumer group: {}",
                context.consumer_group
            );
        }
    }

    /// Invoked after message consumption completes.
    ///
    /// Retrieves the `SubBefore` trace context from `context.mq_trace_context`, calculates
    /// consumption cost time, parses the consumption return type, and creates a `SubAfter`
    /// trace context. Dispatches the context asynchronously. Returns early if the message list
    /// is empty or the `SubBefore` context is missing. Logs warnings on dispatch failure but
    /// does not block.
    fn consume_message_after(&self, context: &mut ConsumeMessageContext) {
        // Early return: empty message list
        if context.msg_list.is_empty() {
            return;
        }

        // Retrieve SubBefore trace context
        let Some(trace_ctx_any) = &context.mq_trace_context else {
            tracing::debug!("No trace context found in consume_message_after, skipping");
            return;
        };

        let Some(sub_before_context) = trace_ctx_any.downcast_ref::<TraceContext>() else {
            tracing::warn!("Failed to downcast mq_trace_context to TraceContext");
            return;
        };

        // Verify SubBefore has trace beans
        let Some(ref sub_before_beans) = sub_before_context.trace_beans else {
            tracing::debug!("SubBefore context has no trace beans, skipping SubAfter");
            return;
        };

        if sub_before_beans.is_empty() {
            return;
        }

        let now_millis = current_millis();
        let cost_time =
            Self::average_cost_time_millis(now_millis, sub_before_context.time_stamp, context.msg_list.len());

        // Parse consumption return type from context properties
        let context_code = self.parse_context_code(context);

        // Create SubAfter trace context (reuses data from SubBefore)
        let sub_after_context = TraceContext {
            trace_type: Some(TraceType::SubAfter),
            time_stamp: now_millis,
            region_id: sub_before_context.region_id.clone(),
            region_name: sub_before_context.region_name.clone(),
            group_name: sub_before_context.group_name.clone(),
            cost_time,
            is_success: context.success,
            request_id: sub_before_context.request_id.clone(),
            context_code,
            access_channel: context.access_channel,
            trace_beans: Some(sub_before_beans.clone()), // Reuse beans from SubBefore
        };

        // Dispatch trace context asynchronously (non-blocking)
        if !self.trace_dispatcher.append(&sub_after_context) {
            tracing::warn!(
                "Failed to append SubAfter trace context for consumer group: {}",
                context.consumer_group
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::Mutex;

    use rocketmq_model::message::StoredMessage;

    use super::*;
    use crate::base::access_channel::AccessChannel;
    use crate::trace::trace_dispatcher::TraceDispatcher;

    struct CapturingTraceDispatcher {
        contexts: Mutex<Vec<TraceContext>>,
    }

    impl CapturingTraceDispatcher {
        fn new() -> Self {
            Self {
                contexts: Mutex::new(Vec::new()),
            }
        }

        fn contexts(&self) -> Vec<TraceContext> {
            self.contexts.lock().expect("capture lock").clone()
        }
    }

    impl TraceDispatcher for CapturingTraceDispatcher {
        fn start(&self, _name_srv_addr: &str, _access_channel: AccessChannel) -> crate::ClientResult<()> {
            Ok(())
        }

        fn append(&self, ctx: &dyn Any) -> bool {
            let Some(trace_context) = ctx.downcast_ref::<TraceContext>() else {
                return false;
            };
            self.contexts.lock().expect("capture lock").push(trace_context.clone());
            true
        }

        fn flush(&self) -> crate::ClientResult<()> {
            Ok(())
        }

        fn shutdown(&self) {}

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_mut_any(&mut self) -> &mut dyn Any {
            self
        }
    }

    fn message(topic: &str, offset: i64, region: &str, trace_on: Option<&str>) -> Arc<StoredMessage> {
        let mut msg = StoredMessage {
            topic: CheetahString::from_slice(topic),
            ..Default::default()
        };
        msg.meta.store_host = rocketmq_model::message::HostAddr::V4([127, 0, 0, 1], 10911);
        msg.meta.commit_log_offset = offset;
        msg.properties.set(MessageConst::PROPERTY_MSG_REGION, region).unwrap();
        if let Some(trace_on) = trace_on {
            msg.properties
                .set(MessageConst::PROPERTY_TRACE_SWITCH, trace_on)
                .unwrap();
        }
        Arc::new(msg)
    }

    #[test]
    fn consume_trace_correlates_producer_unique_id_and_retains_physical_id() {
        let hook = ConsumeMessageTraceHookImpl::new(Arc::new(CapturingTraceDispatcher::new()));
        let mut delivery = message("TopicA", 1, "RegionA", None);
        Arc::make_mut(&mut delivery)
            .properties
            .set(
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                "producer-unique-id",
            )
            .unwrap();
        let (beans, _) = hook.build_trace_beans(&[delivery]).unwrap();
        assert_eq!(beans[0].msg_id, "producer-unique-id");
        assert_eq!(beans[0].offset_msg_id, "7F00000100002A9F0000000000000001");
        let (legacy, _) = hook
            .build_trace_beans(&[message("TopicA", 2, "RegionA", None)])
            .unwrap();
        assert_eq!(legacy[0].msg_id, "7F00000100002A9F0000000000000002");
    }

    #[test]
    fn consume_trace_uses_last_enabled_message_region_like_java() {
        let dispatcher = Arc::new(CapturingTraceDispatcher::new());
        let hook = ConsumeMessageTraceHookImpl::new(dispatcher.clone());
        let messages = vec![
            message("ns%TopicA", 1, "RegionA", None),
            message("ns%TopicB", 2, "RegionDisabled", Some("false")),
            message("ns%TopicC", 3, "RegionC", None),
        ];
        let mut context = ConsumeMessageContext::new(CheetahString::from_static_str("ns%ConsumerGroup"), &messages)
            .with_access_channel(AccessChannel::Cloud)
            .with_success(false);

        hook.consume_message_before(&mut context);
        hook.consume_message_after(&mut context);

        let contexts = dispatcher.contexts();
        assert_eq!(contexts.len(), 2);
        assert_eq!(contexts[0].trace_type, Some(TraceType::SubBefore));
        assert_eq!(contexts[0].region_id.as_str(), "RegionC");
        assert_eq!(contexts[0].group_name.as_str(), "ConsumerGroup");
        assert_eq!(contexts[0].trace_beans.as_ref().map(Vec::len), Some(2));
        assert_eq!(contexts[0].access_channel, None);
        assert_eq!(contexts[1].trace_type, Some(TraceType::SubAfter));
        assert_eq!(contexts[1].region_id.as_str(), "RegionC");
        assert_eq!(contexts[1].access_channel, Some(AccessChannel::Cloud));
        assert!(!contexts[1].is_success);
    }

    #[test]
    fn consume_trace_preserves_resource_prefixes_and_embedded_percent_signs() {
        let dispatcher = Arc::new(CapturingTraceDispatcher::new());
        let hook = ConsumeMessageTraceHookImpl::new(dispatcher.clone());
        let messages = vec![
            message("%DLQ%tenant%orders", 1, "RegionA", None),
            message("tenant%orders%eu", 2, "RegionA", None),
        ];
        let mut context = ConsumeMessageContext::new(CheetahString::from_static_str("%workers"), &messages)
            .with_access_channel(AccessChannel::Local);

        hook.consume_message_before(&mut context);
        hook.consume_message_after(&mut context);

        let contexts = dispatcher.contexts();
        assert_eq!(contexts.len(), 2);
        for trace in contexts {
            assert_eq!(trace.group_name, "%workers");
            let beans = trace.trace_beans.unwrap();
            assert_eq!(beans[0].topic, "%DLQ%orders");
            assert_eq!(beans[1].topic, "orders%eu");
        }
    }

    #[test]
    fn consume_trace_after_handles_future_timestamp_without_underflow() {
        let dispatcher = Arc::new(CapturingTraceDispatcher::new());
        let hook = ConsumeMessageTraceHookImpl::new(dispatcher.clone());
        let messages = vec![message("TopicA", 1, "RegionA", None)];
        let future_before_context = TraceContext {
            trace_type: Some(TraceType::SubBefore),
            time_stamp: current_millis().saturating_add(60_000),
            region_id: CheetahString::from_static_str("RegionA"),
            region_name: CheetahString::new(),
            group_name: CheetahString::from_static_str("ConsumerGroup"),
            cost_time: 0,
            is_success: true,
            request_id: CheetahString::from_static_str("request-a"),
            context_code: 0,
            access_channel: None,
            trace_beans: Some(vec![TraceBean::default()]),
        };
        let mut context = ConsumeMessageContext::new(CheetahString::from_static_str("ConsumerGroup"), &messages)
            .with_trace_context(Arc::new(future_before_context));

        hook.consume_message_after(&mut context);

        let contexts = dispatcher.contexts();
        assert_eq!(contexts.len(), 1);
        assert_eq!(contexts[0].trace_type, Some(TraceType::SubAfter));
        assert_eq!(contexts[0].cost_time, 0);
    }

    #[test]
    fn average_cost_time_uses_java_per_message_shape_without_panics() {
        assert_eq!(
            ConsumeMessageTraceHookImpl::average_cost_time_millis(1_100, 1_000, 4),
            25
        );
        assert_eq!(
            ConsumeMessageTraceHookImpl::average_cost_time_millis(1_000, 1_100, 4),
            0
        );
        assert_eq!(
            ConsumeMessageTraceHookImpl::average_cost_time_millis(1_100, 1_000, 0),
            0
        );
        assert_eq!(
            ConsumeMessageTraceHookImpl::average_cost_time_millis(u64::MAX, 0, 1),
            i32::MAX
        );
    }
}
