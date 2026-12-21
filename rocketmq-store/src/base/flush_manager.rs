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

use crate::append::AppendMessage;

use crate::base::message_result::AppendMessageResult;
use crate::base::message_status_enum::PutMessageStatus;

pub use rocketmq_store_local::flush::SyncFlushRuntimeInfo;

/// Manages message flushing to disk, including disk-flush requests through shared references.
#[trait_variant::make(Send)]
pub trait FlushManager: Sync {
    /// Starts the flush manager. This should be called when the broker starts up.
    fn start(&mut self);

    /// Shuts down the flush manager. This should be called when the broker is shutting down.
    fn shutdown(&mut self);

    /// Wakes up the flush manager to flush messages to disk. This should be called when new
    /// messages are available to be flushed.
    fn wake_up_flush(&self);

    /// Wakes the commit worker if one is configured. With the transient store pool
    /// enabled, the worker commits buffered data before it can be flushed.
    /// This call does not wait for disk durability.
    fn wake_up_commit(&self);

    /// Coordinates flushing for a message that has already been appended.
    ///
    /// In `SyncFlush` mode, the default manager waits for a group commit through the
    /// end of the append when `message_ext.waits_for_store()` is true. Otherwise,
    /// including in `AsyncFlush` mode, it requests a wake-up from the configured
    /// commit or flush service without waiting for disk I/O.
    ///
    /// # Arguments
    ///
    /// * `result` - The result of appending the message to the message store.
    /// * `message_ext` - The message to be flushed to disk.
    ///
    /// # Returns
    ///
    /// `PutOk` confirms disk durability only on the group commit wait path.
    /// The default manager returns `FlushDiskTimeout` if the required service is
    /// unavailable or the requested group commit fails or times out.
    async fn handle_disk_flush(&self, result: &AppendMessageResult, message_ext: &AppendMessage) -> PutMessageStatus;
}
