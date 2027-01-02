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

use std::sync::Arc;
use std::sync::Weak;

use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigSerializeWrapper;
use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;
use rocketmq_protocol::protocol::DataVersion;

use super::topic_config_coordinator::topic_config_command_result;
use super::topic_config_coordinator::TopicConfigCoordinator;
use super::topic_queue_mapping_manager::TopicQueueMappingManager;
use crate::broker_error;
use crate::broker_error::BrokerResult;

/// Access to the broker-owned metadata stores. The caller serializes replication
/// and verifies the source's leadership before installing a complete snapshot.
#[derive(Clone)]
pub(crate) struct TopicReplicaStore {
    coordinator: Weak<TopicConfigCoordinator>,
    mappings: Weak<TopicQueueMappingManager>,
}

impl TopicReplicaStore {
    pub(crate) fn new(coordinator: &Arc<TopicConfigCoordinator>, mappings: &Arc<TopicQueueMappingManager>) -> Self {
        Self {
            coordinator: Arc::downgrade(coordinator),
            mappings: Arc::downgrade(mappings),
        }
    }

    fn managers(&self) -> BrokerResult<(Arc<TopicConfigCoordinator>, Arc<TopicQueueMappingManager>)> {
        let coordinator = self
            .coordinator
            .upgrade()
            .ok_or_else(|| broker_error::not_initialized("topic config coordinator"))?;
        let mappings = self
            .mappings
            .upgrade()
            .ok_or_else(|| broker_error::not_initialized("topic queue mapping manager"))?;
        Ok((coordinator, mappings))
    }

    pub(crate) fn versions(&self) -> BrokerResult<(DataVersion, DataVersion)> {
        let (coordinator, mappings) = self.managers()?;
        Ok((coordinator.manager().data_version(), mappings.data_version()))
    }

    pub(crate) fn capture(&self) -> BrokerResult<TopicConfigAndMappingSerializeWrapper> {
        let (coordinator, mappings) = self.managers()?;
        let (topic_config_table, data_version) = coordinator.manager().metadata_snapshot();
        let (topic_queue_mapping_detail_map, mapping_data_version) = mappings.metadata_snapshot();
        if coordinator.manager().data_version() != data_version {
            return Err(broker_error::service_failed("topic_replica_capture_changed"));
        }
        Ok(TopicConfigAndMappingSerializeWrapper {
            topic_config_serialize_wrapper: TopicConfigSerializeWrapper {
                topic_config_table,
                data_version,
            },
            topic_queue_mapping_detail_map,
            mapping_data_version,
            ..Default::default()
        })
    }

    pub(crate) async fn install(&self, snapshot: TopicConfigAndMappingSerializeWrapper) -> BrokerResult<()> {
        let (coordinator, mappings) = self.managers()?;
        validate_snapshot(&snapshot, mappings.broker_config.broker_name().as_str())?;

        // A re-elected primary can have different contents at the same version.
        // Replace both full tables, including deletions, using the same reply-topic
        // compatibility rule that applies when loading the local topic file.
        let topics = snapshot.topic_config_serialize_wrapper;
        coordinator
            .manager()
            .replace_topic_config_table(topics.topic_config_table, &topics.data_version);
        mappings.replace_replica_table(snapshot.topic_queue_mapping_detail_map, &snapshot.mapping_data_version);
        persist_pair(
            &coordinator,
            &mappings,
            topics.data_version,
            snapshot.mapping_data_version,
        )
        .await
    }

    pub(crate) async fn persist_current(&self) -> BrokerResult<()> {
        let (coordinator, mappings) = self.managers()?;
        let topic_version = coordinator.manager().data_version();
        let mapping_version = mappings.data_version();
        persist_pair(&coordinator, &mappings, topic_version, mapping_version).await
    }
}

async fn persist_pair(
    coordinator: &TopicConfigCoordinator,
    mappings: &TopicQueueMappingManager,
    topic_version: DataVersion,
    mapping_version: DataVersion,
) -> BrokerResult<()> {
    // A previous attempt may have installed both in memory but failed either
    // write. Every acknowledgement needs two confirmed persistence outcomes.
    coordinator
        .persist_and_wait()
        .await
        .and_then(topic_config_command_result)?;
    mappings.persist_current().await?;
    if coordinator.manager().data_version() != topic_version || mappings.data_version() != mapping_version {
        return Err(broker_error::service_failed("topic_replica_persist_changed"));
    }
    Ok(())
}

fn validate_snapshot(snapshot: &TopicConfigAndMappingSerializeWrapper, broker_name: &str) -> BrokerResult<()> {
    if snapshot.topic_config_serialize_wrapper.data_version.counter() < 0 || snapshot.mapping_data_version.counter() < 0
    {
        return Err(broker_error::invalid_argument("invalid replica version counter"));
    }
    let topics = &snapshot.topic_config_serialize_wrapper.topic_config_table;
    for (name, config) in topics {
        // Internal retry, reply and system topics also travel in the full table.
        if name.is_empty()
            || name.chars().any(|c| c.is_whitespace() || c.is_control())
            || config.topic_name.as_ref() != Some(name)
        {
            return Err(broker_error::invalid_argument("invalid replica topic identity"));
        }
        if config.read_queue_nums > i32::MAX as u32 || config.write_queue_nums > i32::MAX as u32 {
            return Err(broker_error::invalid_argument("invalid replica topic queue count"));
        }
    }
    for (name, detail) in &snapshot.topic_queue_mapping_detail_map {
        let info = &detail.topic_queue_mapping_info;
        if !topics.contains_key(name)
            || info.topic.as_ref() != Some(name)
            || info.bname.as_deref() != Some(broker_name)
            || info.total_queues <= 0
            || info.epoch < 0
        {
            return Err(broker_error::invalid_argument("invalid replica mapping identity"));
        }
        let valid_id = |id: &i32| (0..info.total_queues).contains(id);
        if let Some(ids) = &info.curr_id_map {
            if ids.iter().any(|(id, queue)| !valid_id(id) || *queue < 0) {
                return Err(broker_error::invalid_argument("invalid replica queue id"));
            }
        }
        if let Some(queues) = &detail.hosted_queues {
            for (id, items) in queues {
                // Older segments can refer to a different broker after migration.
                if !valid_id(id)
                    || items.iter().any(|item| {
                        item.queue_id < 0
                            || item.gen < 0
                            || item.bname.as_deref().is_none_or(|name| name.trim().is_empty())
                    })
                {
                    return Err(broker_error::invalid_argument("invalid replica queue history"));
                }
            }
        }
    }
    for (name, info) in &snapshot.topic_queue_mapping_info_map {
        let detail = snapshot.topic_queue_mapping_detail_map.get(name);
        if detail.is_none_or(|detail| &TopicQueueMappingDetail::clone_as_mapping_info(detail) != info) {
            return Err(broker_error::invalid_argument("incomplete replica mapping details"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;
    use std::time::Duration;

    use rocketmq_model::common::mix_all;
    use rocketmq_model::topic::TopicConfig;
    use rocketmq_protocol::protocol::static_topic::logic_queue_mapping_item::LogicQueueMappingItem;
    use rocketmq_protocol::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_runtime::ShutdownDeadline;
    use rocketmq_store::MessageStoreConfig;
    use tempfile::TempDir;

    use super::*;
    use crate::config::broker_config::BrokerConfig;
    use crate::config::config_manager::ConfigManager;
    use crate::topic::manager::topic_config_manager::TopicConfigManager;

    struct Fixture {
        runtime: RuntimeContext,
        coordinator: Arc<TopicConfigCoordinator>,
        mappings: Arc<TopicQueueMappingManager>,
        store: TopicReplicaStore,
    }

    impl Fixture {
        fn new(dir: &TempDir) -> Self {
            let runtime = RuntimeContext::from_current("topic-replica-test");
            let broker = Arc::new(BrokerConfig {
                store_path_root_dir: dir.path().to_string_lossy().into_owned().into(),
                ..Default::default()
            });
            let manager = TopicConfigManager::new(&broker, &MessageStoreConfig::default(), true, None);
            let coordinator = Arc::new(TopicConfigCoordinator::new(
                Arc::new(manager),
                runtime.service_context("topic-config"),
            ));
            let mappings = Arc::new(TopicQueueMappingManager::new_with_service_context(
                broker,
                runtime.service_context("topic-mapping"),
            ));
            let store = TopicReplicaStore::new(&coordinator, &mappings);
            Self {
                runtime,
                coordinator,
                mappings,
                store,
            }
        }

        fn snapshot(&self, topic: &str) -> TopicConfigAndMappingSerializeWrapper {
            let mut snapshot = self.store.capture().unwrap();
            let topics = &mut snapshot.topic_config_serialize_wrapper;
            topics
                .topic_config_table
                .insert(topic.into(), TopicConfig::with_queues(topic, 1, 1));
            topics.data_version = DataVersion::with_values(1, 21, 3);
            let broker = self.mappings.broker_config.broker_name();
            let mut mapping = TopicQueueMappingDetail {
                topic_queue_mapping_info: TopicQueueMappingInfo::new(topic.into(), 1, broker.clone(), 5),
                ..Default::default()
            };
            TopicQueueMappingDetail::put_mapping_info(
                &mut mapping,
                0,
                vec![LogicQueueMappingItem {
                    bname: Some(broker.clone()),
                    ..Default::default()
                }],
            );
            snapshot.topic_queue_mapping_detail_map.insert(topic.into(), mapping);
            snapshot.mapping_data_version = DataVersion::with_values(2, 34, 5);
            snapshot
        }

        fn assert_snapshot(&self, expected: &TopicConfigAndMappingSerializeWrapper) {
            let actual = self.store.capture().unwrap();
            assert_eq!(
                actual.topic_config_serialize_wrapper,
                expected.topic_config_serialize_wrapper
            );
            assert_eq!(
                actual.topic_queue_mapping_detail_map,
                expected.topic_queue_mapping_detail_map
            );
            assert_eq!(
                self.store.versions().unwrap(),
                (
                    expected.topic_config_serialize_wrapper.data_version.clone(),
                    expected.mapping_data_version.clone()
                )
            );
        }

        async fn shutdown(self) {
            let report = self
                .coordinator
                .shutdown_until(ShutdownDeadline::after(Duration::from_secs(5)))
                .await;
            assert!(report.can_unregister(), "{report:?}");
            assert!(self.runtime.shutdown_tasks(Duration::from_secs(1)).await.is_healthy());
        }
    }

    #[tokio::test]
    async fn authoritative_snapshot_replaces_equal_version_conflicts_and_deletions_before_restart() {
        let dir = TempDir::new().unwrap();
        let fixture = Fixture::new(&dir);
        let original = fixture.snapshot("OldTopic");
        let current = fixture.snapshot("NewTopic");
        fixture.store.install(original).await.unwrap();
        fixture.store.install(current.clone()).await.unwrap();
        fixture.assert_snapshot(&current);

        // Reload before shutdown can persist an extra copy of the topic table.
        let restarted = Fixture::new(&dir);
        assert!(restarted.coordinator.load().await.unwrap());
        assert!(restarted.mappings.load());
        restarted.assert_snapshot(&current);
        restarted.shutdown().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn retry_confirms_both_files_after_each_persistence_failure() {
        let dir = TempDir::new().unwrap();
        let fixture = Fixture::new(&dir);
        let snapshot = fixture.snapshot("Retried");
        let topics = fixture.coordinator.manager().config_file_path();
        let mappings = fixture.mappings.config_file_path();

        fs::create_dir_all(&topics).unwrap();
        assert!(fixture.store.install(snapshot.clone()).await.is_err());
        fixture.assert_snapshot(&snapshot);
        assert!(!Path::new(&mappings).exists());
        fs::remove_dir(&topics).unwrap();

        fs::create_dir_all(&mappings).unwrap();
        assert!(fixture.store.install(snapshot.clone()).await.is_err());
        assert!(Path::new(&topics).is_file());
        assert!(fixture.store.persist_current().await.is_err());
        fs::remove_dir(&mappings).unwrap();
        fixture.store.install(snapshot.clone()).await.unwrap();
        assert!(Path::new(&mappings).is_file());
        fs::remove_file(&topics).unwrap();
        fixture.store.persist_current().await.unwrap();
        assert!(Path::new(&topics).is_file());
        fixture.assert_snapshot(&snapshot);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn rejects_invalid_snapshots_before_changing_either_table() {
        let dir = TempDir::new().unwrap();
        let fixture = Fixture::new(&dir);
        let initial = fixture.store.capture().unwrap();
        let valid = fixture.snapshot("Mapped");
        let invalid_version = valid.clone();
        invalid_version.mapping_data_version.set_counter(-1);
        let mut mismatched_topic = valid.clone();
        mismatched_topic
            .topic_config_serialize_wrapper
            .topic_config_table
            .get_mut("Mapped")
            .unwrap()
            .topic_name = None;
        let mut orphan = valid.clone();
        orphan
            .topic_config_serialize_wrapper
            .topic_config_table
            .remove("Mapped");
        let mut mismatched_mapping = valid.clone();
        mismatched_mapping
            .topic_queue_mapping_detail_map
            .get_mut("Mapped")
            .unwrap()
            .topic_queue_mapping_info
            .topic = Some("Other".into());
        let mut invalid_queue = valid.clone();
        let mapping = invalid_queue.topic_queue_mapping_detail_map.get_mut("Mapped").unwrap();
        mapping.hosted_queues.as_mut().unwrap().get_mut(&0).unwrap()[0].queue_id = -1;
        let mut foreign_owner = valid.clone();
        foreign_owner
            .topic_queue_mapping_detail_map
            .get_mut("Mapped")
            .unwrap()
            .topic_queue_mapping_info
            .bname = Some("other-broker".into());
        let mut summary_only = valid;
        let detail = summary_only.topic_queue_mapping_detail_map.remove("Mapped").unwrap();
        summary_only
            .topic_queue_mapping_info_map
            .insert("Mapped".into(), TopicQueueMappingDetail::clone_as_mapping_info(&detail));
        for invalid in [
            invalid_version,
            mismatched_topic,
            orphan,
            mismatched_mapping,
            invalid_queue,
            foreign_owner,
            summary_only,
        ] {
            assert!(fixture.store.install(invalid).await.is_err());
            fixture.assert_snapshot(&initial);
        }
        assert!(!Path::new(&fixture.coordinator.manager().config_file_path()).exists());
        assert!(!Path::new(&fixture.mappings.config_file_path()).exists());
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn accepts_java_numeric_queue_keys_and_migrated_queue_history() {
        let dir = TempDir::new().unwrap();
        let fixture = Fixture::new(&dir);
        let mut snapshot = fixture.snapshot("Migrated");
        let detail = snapshot.topic_queue_mapping_detail_map.get_mut("Migrated").unwrap();
        let history = detail.hosted_queues.as_mut().unwrap().get_mut(&0).unwrap();
        history[0].gen = 1;
        history.insert(
            0,
            LogicQueueMappingItem {
                bname: Some("previous-broker".into()),
                end_offset: 12,
                ..Default::default()
            },
        );
        detail.topic_queue_mapping_info.curr_id_map = Some(TopicQueueMappingDetail::build_id_map(detail));
        let java = serde_json::to_string(&snapshot).unwrap().replace(r#"{"0":"#, "{0:");
        assert!(java.contains(r#""hostedQueues":{0:"#));
        let decoded = TopicConfigAndMappingSerializeWrapper::decode(java.as_bytes()).unwrap();
        fixture.store.install(decoded).await.unwrap();
        fixture.assert_snapshot(&snapshot);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn legacy_snapshot_restores_cluster_reply_topic_and_store_does_not_own_managers() {
        let dir = TempDir::new().unwrap();
        let fixture = Fixture::new(&dir);
        let expected = fixture.snapshot("Legacy");
        let mut legacy = expected.clone();
        let reply = mix_all::get_reply_topic(&fixture.mappings.broker_config.broker_identity.broker_cluster_name);
        assert!(legacy
            .topic_config_serialize_wrapper
            .topic_config_table
            .remove(reply.as_str())
            .is_some());
        let store = fixture.store.clone();
        store.install(legacy).await.unwrap();
        fixture.assert_snapshot(&expected);
        fixture.shutdown().await;
        assert!(store.capture().is_err());
        assert!(store.versions().is_err());
        assert!(store.persist_current().await.is_err());
        assert!(store.install(expected).await.is_err());
    }
}
