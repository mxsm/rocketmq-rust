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

use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_store_local::consume_queue::root::ConsumeQueueDispatchRoot;

use crate::base::commit_log_dispatcher::CommitLogDispatcher;
use crate::base::dispatch_request::DispatchRequest;
use crate::queue::consume_queue_store::ConsumeQueueStoreTrait;
use crate::queue::local_file_consume_queue_store::ConsumeQueueStore;

pub struct CommitLogDispatcherBuildConsumeQueue {
    root: ConsumeQueueDispatchRoot<ConsumeQueueStore>,
}

/// Whether consumers may see the message: prepared and rolled back transactions stay hidden.
fn has_consume_queue_entry(dispatch_request: &DispatchRequest) -> bool {
    matches!(
        MessageSysFlag::get_transaction_value(dispatch_request.sys_flag),
        MessageSysFlag::TRANSACTION_NOT_TYPE | MessageSysFlag::TRANSACTION_COMMIT_TYPE
    )
}

impl CommitLogDispatcherBuildConsumeQueue {
    pub fn new(consume_queue_store: ConsumeQueueStore) -> Self {
        Self {
            root: ConsumeQueueDispatchRoot::new(consume_queue_store),
        }
    }
}

impl CommitLogDispatcher for CommitLogDispatcherBuildConsumeQueue {
    fn supports_parallel_dispatch(&self) -> bool {
        true
    }

    fn dispatch(&self, dispatch_request: &mut DispatchRequest) {
        let eligible = has_consume_queue_entry(dispatch_request);
        self.root.dispatch(eligible, dispatch_request, |store, request| {
            store.put_message_position_info_wrapper(request);
        });
    }

    fn dispatch_batch(&self, dispatch_requests: &mut [DispatchRequest]) {
        let eligible: Vec<&DispatchRequest> = dispatch_requests
            .iter()
            .filter(|request| has_consume_queue_entry(request))
            .collect();
        self.root.adapter().put_message_positions(&eligible);
    }

    fn dispatch_progress_offset(&self, _commit_log_min_offset: i64) -> Option<i64> {
        self.root
            .progress_offset(ConsumeQueueStore::get_max_phy_offset_in_consume_queue_global)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::config::store_runtime_config::StoreRuntimeConfig;

    use super::*;
    use crate::config::message_store_config::MessageStoreConfig;

    #[test]
    fn prepared_and_rollback_transactions_skip_consume_queue_dispatch() {
        let store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-dispatch-test"),
            Arc::new(MessageStoreConfig::default()),
            Arc::new(StoreRuntimeConfig::default()),
        );
        let dispatcher = CommitLogDispatcherBuildConsumeQueue::new(store);

        for transaction_type in [
            MessageSysFlag::TRANSACTION_PREPARED_TYPE,
            MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
        ] {
            let mut request = DispatchRequest {
                sys_flag: transaction_type,
                ..DispatchRequest::default()
            };
            dispatcher.dispatch(&mut request);
        }

        assert_eq!(dispatcher.dispatch_progress_offset(0), None);
    }
}
