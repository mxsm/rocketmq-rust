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

//! The map may sort brokers and instances, but only source row indices move.

use std::collections::BTreeMap;

use crate::view_model::BrokerMetric;
use crate::view_model::Rate;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BrokerMap {
    pub(crate) rows: Vec<BrokerMetric>,
    pub(crate) maximum: Option<Rate>,
    /// The six-column projection and the raw table pan independently.
    pub(crate) first_column: usize,
    clusters: Vec<Cluster>,
    positions: Vec<Position>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cluster {
    pub(crate) brokers: Vec<Broker>,
    pub(crate) instances: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Broker {
    pub(crate) indices: Vec<usize>,
    /// Enough space for a marker, the longest #ID in this group and padding.
    pub(crate) pitch: u16,
}

/// Reverse lookup for a source row. A broker name is only unique within its cluster.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) cluster: usize,
    pub(crate) broker: usize,
    pub(crate) instance: usize,
}

impl BrokerMap {
    pub(crate) const COLUMNS: [usize; 6] = [1, 2, 3, 5, 6, 7];

    pub(crate) fn move_columns(&mut self, delta: isize) {
        self.first_column = self
            .first_column
            .saturating_add_signed(delta)
            .min(Self::COLUMNS.len() - 1);
    }

    pub(super) fn new(rows: Vec<BrokerMetric>, count: usize) -> Option<Self> {
        if rows.len() != count {
            return None;
        }
        let mut groups = BTreeMap::<&str, BTreeMap<&str, Vec<usize>>>::new();
        let mut maximum = None;
        for (index, row) in rows.iter().enumerate() {
            if row.row_index != index {
                return None;
            }
            groups
                .entry(&row.cluster)
                .or_default()
                .entry(&row.broker)
                .or_default()
                .push(index);
            for rate in [row.input, row.output] {
                if rate > maximum {
                    maximum = rate;
                }
            }
        }
        let mut positions = vec![Position::default(); count];
        let mut clusters = Vec::with_capacity(groups.len());
        for (cluster, brokers) in groups.into_values().enumerate() {
            let mut members = Vec::with_capacity(brokers.len());
            let mut instances = 0;
            for (broker, mut indices) in brokers.into_values().enumerate() {
                indices.sort_unstable_by_key(|&index| (rows[index].broker_id, index));
                for (instance, &index) in indices.iter().enumerate() {
                    positions[index] = Position {
                        cluster,
                        broker,
                        instance,
                    };
                }
                let largest = rows[*indices.last()?].broker_id;
                instances += indices.len();
                let pitch = 6 + largest.checked_ilog10().unwrap_or(0) as u16;
                members.push(Broker { indices, pitch });
            }
            clusters.push(Cluster {
                brokers: members,
                instances,
            });
        }
        Some(Self {
            rows,
            maximum,
            first_column: 0,
            clusters,
            positions,
        })
    }

    pub(crate) fn cluster(&self, cursor: usize) -> (&Cluster, Position) {
        let position = self.positions[cursor];
        (&self.clusters[position.cluster], position)
    }

    pub(crate) fn cluster_count(&self) -> usize {
        self.clusters.len()
    }
}
