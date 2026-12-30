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

use std::collections::HashMap;
use std::sync::Arc;

use cheetah_string::CheetahString;

use crate::consume_queue::extension::CqExtUnit;

/// A trait for filtering messages.
pub trait MessageFilter: Send + Sync {
    /// Reports whether commit-log payload bytes are required after consume-queue matching.
    ///
    /// Implementations that can decide entirely from consume-queue metadata should return
    /// `false`, allowing the store to retain an owner-backed transfer range instead of creating a
    /// payload snapshot.
    fn requires_commit_log_payload(&self) -> bool {
        true
    }

    /// Checks whether the message passes the consume-queue prefilter.
    ///
    /// # Arguments
    ///
    /// * `tags_code` - An optional tag code.
    /// * `cq_ext_unit` - An optional reference to a `CqExtUnit`.
    ///
    /// # Returns
    ///
    /// * `false` rejects the message at this stage. `true` allows further filtering
    ///   and does not guarantee a final match.
    fn is_matched_by_consume_queue(&self, tags_code: Option<i64>, cq_ext_unit: Option<&CqExtUnit>) -> bool;

    /// Checks if the message is matched by the commit log.
    ///
    /// # Arguments
    ///
    /// * `msg_buffer` - An optional shared slice of the message bytes.
    /// * `properties` - An optional reference to a map of properties.
    ///
    /// # Returns
    ///
    /// * `true` if the message is matched, `false` otherwise.
    fn is_matched_by_commit_log(
        &self,
        msg_buffer: Option<&[u8]>,
        properties: Option<&HashMap<CheetahString, CheetahString>>,
    ) -> bool;
}

/// Type alias for an atomically reference-counted message filter.
///
/// This is the standard way to share a [`MessageFilter`] implementation across multiple
/// threads or components. The `Arc` provides thread-safe reference counting.
pub type ArcMessageFilter = Arc<dyn MessageFilter>;
