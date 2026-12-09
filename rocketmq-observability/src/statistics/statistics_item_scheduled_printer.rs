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

use crate::statistics::statistics_item::StatisticsItem;

/// A placeholder printer for statistics items.
///
/// [`Self::schedule`] and [`Self::remove`] are no-ops.
pub struct StatisticsItemScheduledPrinter;

impl StatisticsItemScheduledPrinter {
    /// Receives an item scheduling notification as a no-op.
    pub fn schedule(&self, _statistics_item: &StatisticsItem) {}

    /// Receives an item removal notification as a no-op.
    pub fn remove(&self, _statistics_item: &StatisticsItem) {}
}
