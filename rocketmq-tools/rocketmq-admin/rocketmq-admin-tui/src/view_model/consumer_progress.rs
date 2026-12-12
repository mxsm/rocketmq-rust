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

//! Keep the raw table and its typed queue data in the same DTO order.

use rocketmq_admin_core::client_adapter::services::consumer::ConsumerGroupProgressResult;

use super::TableViewModel;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueMetrics {
    pub(crate) consumer_group: String,
    pub(crate) rows: Vec<QueueMetric>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueMetric {
    pub(crate) row_index: usize,
    pub(crate) topic: String,
    pub(crate) broker_name: String,
    pub(crate) queue_id: i32,
    pub(crate) broker_offset: i64,
    pub(crate) consumer_offset: i64,
    pub(crate) client_ip: Option<String>,
    pub(crate) diff: i64,
    pub(crate) inflight: i64,
    pub(crate) last_timestamp: i64,
}

impl QueueMetrics {
    pub(crate) fn matches_rows(&self, count: usize) -> bool {
        self.rows.len() == count && self.rows.iter().enumerate().all(|(index, row)| row.row_index == index)
    }

    // The table holds a Box. Count its allocation, all vector slots, and the strings they own.
    pub(super) fn retained_bytes(&self) -> usize {
        let storage = size_of::<Self>()
            .saturating_add(self.consumer_group.capacity())
            .saturating_add(self.rows.capacity().saturating_mul(size_of::<QueueMetric>()));
        self.rows.iter().fold(storage, |bytes, row| {
            bytes
                .saturating_add(row.topic.capacity())
                .saturating_add(row.broker_name.capacity())
                .saturating_add(row.client_ip.as_ref().map_or(0, String::capacity))
        })
    }
}

impl TableViewModel {
    pub(super) fn consumer_group(
        title: String,
        consumer_group: Option<String>,
        progress: &ConsumerGroupProgressResult,
    ) -> Self {
        let mut headers = vec!["Topic", "Broker", "Queue ID", "Broker Offset", "Consumer Offset"];
        if progress.show_client_ip {
            headers.push("Client IP");
        }
        headers.extend(["Diff", "Inflight", "Last Timestamp"]);

        let mut rows = Vec::with_capacity(progress.rows.len());
        let mut queue_metrics = consumer_group
            .filter(|name| !name.trim().is_empty())
            .map(|consumer_group| {
                Box::new(QueueMetrics {
                    consumer_group,
                    rows: Vec::with_capacity(progress.rows.len()),
                })
            });
        for (row_index, row) in progress.rows.iter().enumerate() {
            let mut cells = Vec::with_capacity(headers.len());
            cells.extend([
                row.topic.to_string(),
                row.broker_name.to_string(),
                row.queue_id.to_string(),
                row.broker_offset.to_string(),
                row.consumer_offset.to_string(),
            ]);
            if progress.show_client_ip {
                cells.push(row.client_ip.clone().unwrap_or_default());
            }
            cells.extend([
                row.diff.to_string(),
                row.inflight.to_string(),
                row.last_timestamp.to_string(),
            ]);
            rows.push(cells);

            if let Some(metrics) = &mut queue_metrics {
                metrics.rows.push(QueueMetric {
                    row_index,
                    topic: row.topic.to_string(),
                    broker_name: row.broker_name.to_string(),
                    queue_id: row.queue_id,
                    broker_offset: row.broker_offset,
                    consumer_offset: row.consumer_offset,
                    client_ip: row.client_ip.as_ref().filter(|_| progress.show_client_ip).cloned(),
                    diff: row.diff,
                    inflight: row.inflight,
                    last_timestamp: row.last_timestamp,
                });
            }
        }
        Self {
            title,
            headers: headers.into_iter().map(str::to_owned).collect(),
            rows,
            metrics: queue_metrics.map(super::TableMetrics::Queues),
        }
    }
}

#[cfg(test)]
mod tests;
