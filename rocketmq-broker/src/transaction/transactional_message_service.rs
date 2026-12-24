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

use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::protocol::header::end_transaction_request_header::EndTransactionRequestHeader;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::PutMessageResult;

use crate::transaction::operation_result::OperationResult;
use crate::transaction::transaction_metrics::TransactionMetrics;
use crate::transaction::transactional_message_check_listener::TransactionalMessageCheckListener;

/// Trait defining the transactional message service.
/// This trait provides methods for preparing, committing, rolling back, and checking transactional
/// messages, as well as managing the state of the transactional message service.
#[trait_variant::make(Send)]
pub(crate) trait TransactionalMessageService: Sync + 'static {
    /// Prepares a transactional message.
    ///
    /// # Arguments
    ///
    /// * `message_inner` - The inner message to be prepared.
    ///
    /// # Returns
    ///
    /// A `PutMessageResult` indicating the result of the message preparation.
    async fn prepare_message(&self, message_inner: AppendMessage) -> PutMessageResult;

    /// Queues the prepared message's queue offset for inclusion in a batched
    /// transaction removal record.
    ///
    /// Returns `true` if the operation queue accepts the offset and `false` if
    /// it cannot be queued. Acceptance does not confirm that the removal record
    /// has been written to the store.
    async fn delete_prepare_message(&self, message_ext: &StoredMessage) -> bool;

    /// Looks up the prepared message at `request_header.commit_log_offset` for commit.
    ///
    /// # Arguments
    ///
    /// * `request_header` - The request header containing the transaction details.
    ///
    /// # Returns
    ///
    /// An `OperationResult` for the lookup. In the default service, `Success` means the
    /// prepared message was found. The processor still has to validate it, send the final
    /// message and request removal of the prepared message.
    async fn commit_message(&self, request_header: &EndTransactionRequestHeader) -> OperationResult;

    /// Looks up the prepared message at `request_header.commit_log_offset` for rollback.
    ///
    /// # Arguments
    ///
    /// * `request_header` - The request header containing the transaction details.
    ///
    /// # Returns
    ///
    /// An `OperationResult` for the lookup. In the default service, `Success` means the
    /// prepared message was found. The processor still has to validate it and request
    /// removal of the prepared message.
    async fn rollback_message(&self, request_header: &EndTransactionRequestHeader) -> OperationResult;

    /// Checks the state of transactional messages.
    ///
    /// # Arguments
    ///
    /// * `transaction_timeout` - The timeout for the transaction.
    /// * `transaction_check_max` - The maximum number of transaction checks.
    async fn check<Listener: TransactionalMessageCheckListener + Clone>(
        &self,
        transaction_timeout: u64,
        transaction_check_max: i32,
        listener: Listener,
    );

    /// Gets the transaction metrics.
    ///
    /// # Returns
    ///
    /// A reference to the `TransactionMetrics`.
    fn get_transaction_metrics(&self) -> &TransactionMetrics;
}
