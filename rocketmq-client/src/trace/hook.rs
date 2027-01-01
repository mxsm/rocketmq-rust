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

pub mod consume_message_trace_hook_impl;
pub mod default_recall_message_trace_hook;
pub mod end_transaction_trace_hook_impl;
pub mod send_message_trace_hook_impl;

#[cfg(test)]
mod test_support {
    use std::any::Any;
    use std::sync::Mutex;

    use cheetah_string::CheetahString;

    use crate::base::access_channel::AccessChannel;
    use crate::trace::trace_context::TraceContext;
    use crate::trace::trace_dispatcher::TraceDispatcher;

    #[derive(Default)]
    pub(super) struct CapturingTraceDispatcher {
        trace_topic_name: Option<&'static str>,
        client_host: Option<CheetahString>,
        contexts: Mutex<Vec<TraceContext>>,
    }

    impl CapturingTraceDispatcher {
        pub(super) fn new(trace_topic_name: &'static str, client_host: Option<CheetahString>) -> Self {
            Self {
                trace_topic_name: Some(trace_topic_name),
                client_host,
                ..Self::default()
            }
        }

        pub(super) fn contexts(&self) -> Vec<TraceContext> {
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

        fn trace_topic_name(&self) -> Option<&str> {
            self.trace_topic_name
        }

        fn trace_client_host(&self) -> Option<CheetahString> {
            self.client_host.clone()
        }
    }
}
