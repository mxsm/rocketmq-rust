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
#[cfg(feature = "agent-control")]
use rocketmq_admin_core::client_adapter::services::consumer::ScopedConsumerProgressRow;

use super::TableViewModel;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueMetrics {
    pub(crate) consumer_group: String,
    pub(crate) rows: Vec<QueueMetric>,
    show_client_ip: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueMetric {
    pub(crate) row_index: usize,
    pub(crate) topic: String,
    pub(crate) broker_name: String,
    pub(crate) queue_id: i32,
    pub(crate) broker_offset: Option<i64>,
    pub(crate) consumer_offset: Option<i64>,
    pub(crate) client_ip: Option<String>,
    pub(crate) diff: Option<i64>,
    pub(crate) inflight: Option<i64>,
    pub(crate) last_timestamp: i64,
}

impl QueueMetrics {
    #[cfg(feature = "agent-control")]
    pub(crate) fn scoped(consumer_group: &str, rows: &[ScopedConsumerProgressRow]) -> Self {
        use rocketmq_tui_protocol::display_name;

        Self {
            consumer_group: display_name(consumer_group),
            show_client_ip: false,
            rows: rows
                .iter()
                .enumerate()
                .map(|(row_index, row)| QueueMetric {
                    row_index,
                    topic: display_name(&row.topic),
                    broker_name: display_name(&row.broker_name),
                    queue_id: row.queue_id,
                    broker_offset: row.broker_offset,
                    consumer_offset: row.consumer_offset,
                    client_ip: None,
                    diff: row.diff(),
                    inflight: row.inflight(),
                    last_timestamp: row.last_timestamp,
                })
                .collect(),
        }
    }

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

    pub(crate) fn into_table(self, title: String) -> TableViewModel {
        let sample = |value: Option<i64>| value.map_or_else(|| "—".to_owned(), |v| v.to_string());
        let mut headers = vec!["Topic", "Broker", "Queue ID", "Broker Offset", "Consumer Offset"];
        if self.show_client_ip {
            headers.push("Client IP");
        }
        headers.extend(["Diff", "Inflight", "Last Timestamp"]);

        let mut rows = Vec::with_capacity(self.rows.len());
        for row in &self.rows {
            let mut cells = Vec::with_capacity(headers.len());
            cells.extend([
                row.topic.clone(),
                row.broker_name.clone(),
                row.queue_id.to_string(),
                sample(row.broker_offset),
                sample(row.consumer_offset),
            ]);
            if self.show_client_ip {
                cells.push(row.client_ip.clone().unwrap_or_default());
            }
            cells.extend([sample(row.diff), sample(row.inflight), row.last_timestamp.to_string()]);
            rows.push(cells);
        }
        TableViewModel {
            title,
            headers: headers.into_iter().map(str::to_owned).collect(),
            rows,
            metrics: (!self.consumer_group.trim().is_empty()).then(|| super::TableMetrics::Queues(Box::new(self))),
        }
    }
}

impl TableViewModel {
    pub(super) fn consumer_group(
        title: String,
        consumer_group: Option<String>,
        progress: &ConsumerGroupProgressResult,
    ) -> Self {
        // Operator results already carry signed measurements. Preserve them verbatim.
        QueueMetrics {
            consumer_group: consumer_group.unwrap_or_default(),
            show_client_ip: progress.show_client_ip,
            rows: progress
                .rows
                .iter()
                .enumerate()
                .map(|(row_index, row)| QueueMetric {
                    row_index,
                    topic: row.topic.to_string(),
                    broker_name: row.broker_name.to_string(),
                    queue_id: row.queue_id,
                    broker_offset: Some(row.broker_offset),
                    consumer_offset: Some(row.consumer_offset),
                    client_ip: row.client_ip.as_ref().filter(|_| progress.show_client_ip).cloned(),
                    diff: Some(row.diff),
                    inflight: Some(row.inflight),
                    last_timestamp: row.last_timestamp,
                })
                .collect(),
        }
        .into_table(title)
    }
}

#[cfg(test)]
mod tests;
