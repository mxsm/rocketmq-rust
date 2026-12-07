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

//! Per-topic broker entries of the topic tables.

use crate::route::types::RouteBrokerName;

/// The brokers of one topic and a value for each, in insertion order.
///
/// A topic has as many entries as its route is wide, usually a handful, so a vector with linear
/// lookups is both smaller and faster than a map. The outer topic map's shard lock guards it, and
/// route mutations are serialized by the mutation gate, so it needs no locking of its own. A
/// nested `DashMap` here cost about 8 KiB per topic on 16 cores, growing with the core count.
#[derive(Clone, Debug)]
pub(crate) struct BrokerEntries<V> {
    entries: Vec<(RouteBrokerName, V)>,
}

impl<V> Default for BrokerEntries<V> {
    fn default() -> Self {
        Self { entries: Vec::new() }
    }
}

impl<V> BrokerEntries<V> {
    fn position(&self, broker: &str) -> Option<usize> {
        self.entries.iter().position(|(name, _)| name.as_str() == broker)
    }

    pub(crate) fn get(&self, broker: &str) -> Option<&V> {
        self.position(broker).map(|index| &self.entries[index].1)
    }

    pub(crate) fn get_mut(&mut self, broker: &str) -> Option<&mut V> {
        self.position(broker).map(|index| &mut self.entries[index].1)
    }

    pub(crate) fn contains_key(&self, broker: &str) -> bool {
        self.position(broker).is_some()
    }

    /// Sets the value for `broker`, keeping its position if present, and returns the old value.
    pub(crate) fn insert(&mut self, broker: RouteBrokerName, value: V) -> Option<V> {
        match self.position(broker.as_str()) {
            Some(index) => Some(std::mem::replace(&mut self.entries[index].1, value)),
            None => {
                self.entries.push((broker, value));
                None
            }
        }
    }

    pub(crate) fn remove(&mut self, broker: &str) -> Option<V> {
        let index = self.position(broker)?;
        Some(self.entries.remove(index).1)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn first(&self) -> Option<&V> {
        self.entries.first().map(|(_, value)| value)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&RouteBrokerName, &V)> {
        self.entries.iter().map(|(name, value)| (name, value))
    }
}

impl<V> IntoIterator for BrokerEntries<V> {
    type Item = (RouteBrokerName, V);
    type IntoIter = std::vec::IntoIter<(RouteBrokerName, V)>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn insert_replaces_in_place_and_remove_keeps_the_order_of_the_rest() {
        let mut entries = BrokerEntries::default();
        assert_eq!(entries.insert(CheetahString::from_static_str("a"), 1), None);
        assert_eq!(entries.insert(CheetahString::from_static_str("b"), 2), None);
        assert_eq!(entries.insert(CheetahString::from_static_str("c"), 3), None);
        assert_eq!(entries.insert(CheetahString::from_static_str("a"), 10), Some(1));
        assert_eq!(entries.get("a"), Some(&10));
        assert_eq!(entries.remove("b"), Some(2));
        assert_eq!(entries.remove("b"), None);
        let order = entries
            .iter()
            .map(|(name, value)| (name.as_str(), *value))
            .collect::<Vec<_>>();
        assert_eq!(order, [("a", 10), ("c", 3)]);
        assert_eq!(entries.len(), 2);
        assert!(!entries.contains_key("b"));
    }
}
