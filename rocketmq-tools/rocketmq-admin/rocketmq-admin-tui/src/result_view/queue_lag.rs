// Copyright 2026 The RocketMQ Rust Authors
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

//! The chart indexes the immutable queue rows once, without changing their table order.

use std::collections::HashMap;

use crate::view_model::QueueMetrics;

/// Queue IDs are local to a topic and broker. A click resolves to the original row
/// of this execution, even if the active command or its form has since changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueSnapshot {
    pub(crate) execution_id: u64,
    pub(crate) metrics: QueueMetrics,
    pub(crate) table_only: bool,
    topics: Vec<Vec<usize>>,
    /// Original row -> (topic index, position within that topic).
    positions: Vec<(usize, usize)>,
}

impl QueueSnapshot {
    pub(super) fn new(execution_id: u64, metrics: QueueMetrics) -> Self {
        let mut ids = HashMap::new();
        let mut topics: Vec<Vec<usize>> = Vec::new();
        for row in &metrics.rows {
            let index = *ids.entry(row.topic.as_str()).or_insert_with(|| {
                topics.push(Vec::new());
                topics.len() - 1
            });
            topics[index].push(row.row_index);
        }

        let mut positions = vec![(0, 0); metrics.rows.len()];
        for (topic, rows) in topics.iter_mut().enumerate() {
            // Group even interleaved brokers, retaining input order within each broker.
            rows.sort_by_key(|&row| &metrics.rows[row].broker_name);
            for (slot, &row) in rows.iter().enumerate() {
                positions[row] = (topic, slot);
            }
        }

        Self {
            execution_id,
            metrics,
            table_only: false,
            topics,
            positions,
        }
    }

    /// Returns the current topic's table indices and the cursor's slot in that list.
    pub(crate) fn topic(&self, cursor: usize) -> Option<(&[usize], usize)> {
        let &(topic, slot) = self.positions.get(cursor)?;
        Some((&self.topics[topic], slot))
    }
}
