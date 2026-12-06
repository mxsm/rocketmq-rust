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

//! Full-registration snapshots split the way the Java Broker splits them.
//!
//! With split registration enabled, Java `BrokerController#registerBrokerAll` sends one request for
//! every `splitRegistrationSize` topics and a last request with the remaining topics and the static
//! topic mappings. Each request carries its own `DataVersion`, advanced once per request, so a
//! NameServer never treats a later batch as unchanged (apache/rocketmq#10425).

use std::collections::HashMap;

use cheetah_string::CheetahString;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_protocol::protocol::DataVersion;

/// Topic configurations and reserved versions captured for one full registration.
#[derive(Debug)]
pub(crate) struct FullRegistrationSnapshot {
    topic_configs: Vec<TopicConfig>,
    batch_size: usize,
    split_data_versions: Vec<DataVersion>,
    final_data_version: DataVersion,
}

/// Registration requests in sending order: every split batch, then the final request.
#[derive(Debug)]
pub(crate) struct FullRegistrationBatches {
    /// Full batches of exactly the split size, each with its own version.
    pub(crate) split: Vec<(HashMap<CheetahString, TopicConfig>, DataVersion)>,
    /// Topics left after the full batches; sent with the topic queue mappings.
    pub(crate) remaining: HashMap<CheetahString, TopicConfig>,
    pub(crate) final_data_version: DataVersion,
}

/// Returns the batch size when split registration applies, following Java's
/// `topicConfigTable.size() >= splitRegistrationSize` check, which flushes every topic when the
/// configured size is zero or negative.
pub(crate) fn split_batch_size(split_registration: bool, split_registration_size: i32) -> Option<usize> {
    split_registration.then(|| usize::try_from(split_registration_size).unwrap_or(0).max(1))
}

impl FullRegistrationSnapshot {
    /// Reserves one version per full batch and one for the final request.
    ///
    /// `next_version` advances the Broker's topic-config `DataVersion` and returns the new value;
    /// the caller holds the metadata transition lock while this runs, so the captured table and
    /// the reserved versions belong to the same generation.
    pub(crate) fn reserve(
        topic_configs: Vec<TopicConfig>,
        split_registration: bool,
        split_registration_size: i32,
        current_data_version: DataVersion,
        mut next_version: impl FnMut() -> DataVersion,
    ) -> Self {
        let Some(batch_size) = split_batch_size(split_registration, split_registration_size) else {
            return Self {
                topic_configs,
                batch_size: usize::MAX,
                split_data_versions: Vec::new(),
                final_data_version: current_data_version,
            };
        };
        let split_data_versions = (0..topic_configs.len() / batch_size).map(|_| next_version()).collect();
        Self {
            topic_configs,
            batch_size,
            split_data_versions,
            final_data_version: next_version(),
        }
    }

    /// Prepares every captured configuration and groups the results into registration requests.
    ///
    /// # Errors
    ///
    /// Returns the first error from `prepare`.
    pub(crate) fn into_batches<E>(
        self,
        mut prepare: impl FnMut(TopicConfig) -> Result<(CheetahString, TopicConfig), E>,
    ) -> Result<FullRegistrationBatches, E> {
        let prepared = self
            .topic_configs
            .into_iter()
            .map(&mut prepare)
            .collect::<Result<Vec<_>, E>>()?;
        let mut prepared = prepared.into_iter();
        let split = self
            .split_data_versions
            .into_iter()
            .map(|data_version| (prepared.by_ref().take(self.batch_size).collect(), data_version))
            .collect();
        Ok(FullRegistrationBatches {
            split,
            remaining: prepared.collect(),
            final_data_version: self.final_data_version,
        })
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_protocol::protocol::data_version_facade::DataVersionExt;

    use super::*;

    fn configs(count: usize) -> Vec<TopicConfig> {
        (0..count)
            .map(|index| TopicConfig::with_queues(format!("Topic-{index}"), 1, 1))
            .collect()
    }

    fn named(config: TopicConfig) -> Result<(CheetahString, TopicConfig), &'static str> {
        let name = config.topic_name.clone().ok_or("missing topic name")?;
        Ok((name, config))
    }

    fn reserve(count: usize, split: bool, size: i32) -> FullRegistrationSnapshot {
        let mut version = DataVersion::default();
        let current = version.clone();
        FullRegistrationSnapshot::reserve(configs(count), split, size, current, || {
            version.next_version();
            version.clone()
        })
    }

    #[test]
    fn split_registration_sends_full_batches_then_the_remainder() {
        let batches = reserve(2_401, true, 800).into_batches(named).expect("named topics");

        let sizes = batches.split.iter().map(|(topics, _)| topics.len()).collect::<Vec<_>>();
        assert_eq!(sizes, [800, 800, 800]);
        assert_eq!(batches.remaining.len(), 1);
        let counters = batches
            .split
            .iter()
            .map(|(_, version)| version.counter())
            .chain([batches.final_data_version.counter()])
            .collect::<Vec<_>>();
        assert_eq!(counters, [1, 2, 3, 4]);

        let mut topics = batches
            .split
            .iter()
            .flat_map(|(topics, _)| topics.keys())
            .chain(batches.remaining.keys())
            .collect::<Vec<_>>();
        topics.sort();
        topics.dedup();
        assert_eq!(topics.len(), 2_401);
    }

    #[test]
    fn an_exact_multiple_leaves_only_the_mapping_request() {
        let batches = reserve(1_600, true, 800).into_batches(named).expect("named topics");

        assert_eq!(batches.split.len(), 2);
        assert!(batches.remaining.is_empty());
        assert_eq!(batches.final_data_version.counter(), 3);
    }

    #[test]
    fn fewer_topics_than_the_split_size_still_advance_the_final_version() {
        let batches = reserve(5, true, 800).into_batches(named).expect("named topics");

        assert!(batches.split.is_empty());
        assert_eq!(batches.remaining.len(), 5);
        assert_eq!(batches.final_data_version.counter(), 1);
    }

    #[test]
    fn disabled_split_registration_keeps_one_request_and_the_current_version() {
        let batches = reserve(2_401, false, 800).into_batches(named).expect("named topics");

        assert!(batches.split.is_empty());
        assert_eq!(batches.remaining.len(), 2_401);
        assert_eq!(batches.final_data_version.counter(), 0);
    }

    #[test]
    fn non_positive_split_size_sends_one_topic_per_batch() {
        assert_eq!(split_batch_size(true, 0), Some(1));
        assert_eq!(split_batch_size(true, -5), Some(1));
        assert_eq!(split_batch_size(false, 800), None);

        let batches = reserve(3, true, 0).into_batches(named).expect("named topics");
        assert_eq!(batches.split.len(), 3);
        assert!(batches.remaining.is_empty());
    }

    #[test]
    fn a_topic_without_a_name_fails_the_snapshot() {
        let mut topic_configs = configs(2);
        topic_configs[1].topic_name = None;
        let snapshot = FullRegistrationSnapshot::reserve(topic_configs, false, 800, DataVersion::default(), || {
            unreachable!("split registration is disabled")
        });

        assert_eq!(snapshot.into_batches(named).unwrap_err(), "missing topic name");
    }
}
