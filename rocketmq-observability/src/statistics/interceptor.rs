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

/// Observes statistics updates and provides a way to reset interceptor state.
pub trait Interceptor {
    /// Receives the full delta vector after `StatisticsItem` updates its counters,
    /// invocation count and timestamp.
    ///
    /// # Arguments
    ///
    /// * `deltas` - All supplied increments, including any beyond the counter
    ///   count. Changes to this vector do not affect the recorded increments.
    fn inc(&self, deltas: Vec<i64>);

    /// The `reset` method resets the state of the implementing object. The specifics of what
    /// "resetting" means are determined by the implementing type.
    fn reset(&self);
}
