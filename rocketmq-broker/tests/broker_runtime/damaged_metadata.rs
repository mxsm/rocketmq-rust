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

//! Startup with damaged, recovered, missing and Java-written metadata files.

use super::*;

const TOPIC: &str = "OrderPaid";
const GROUP: &str = "GID_billing";

/// One metadata file as the Broker writes it, with a value of a wrong type to put into it.
struct MetadataFile {
    name: &'static str,
    component: &'static str,
    content: String,
    /// A valid field and the same field with a value of a wrong type.
    wrong_type: (&'static str, &'static str),
    /// Text that must still be in the file after the Broker saved it again.
    kept: &'static [&'static str],
}

impl MetadataFile {
    fn damaged(&self, damage: Damage) -> String {
        match damage {
            Damage::Truncated => self.content[..self.content.len() * 2 / 3].to_owned(),
            Damage::WrongType => {
                let (valid, wrong) = self.wrong_type;
                assert_eq!(self.content.matches(valid).count(), 1, "{}", self.name);
                self.content.replace(valid, wrong)
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    Truncated,
    WrongType,
}

const DAMAGES: [Damage; 2] = [Damage::Truncated, Damage::WrongType];

fn metadata_files() -> Vec<MetadataFile> {
    let now = current_millis();
    let file = |name, component, content: String, wrong_type, kept| MetadataFile {
        name,
        component,
        content,
        wrong_type,
        kept,
    };
    vec![
        file(
            "topics.json",
            "topic_config",
            r#"{
  "topicConfigTable": {
    "OrderPaid": {
      "topicName": "OrderPaid", "readQueueNums": 7, "writeQueueNums": 7, "perm": 6,
      "topicFilterType": "SINGLE_TAG", "topicSysFlag": 0, "order": false, "attributes": {}
    }
  },
  "dataVersion": {"stateVersion": 0, "timestamp": 1700000000000, "counter": 3}
}"#
            .to_owned(),
            (r#""perm": 6"#, r#""perm": "6""#),
            &[r#""readQueueNums": 7"#] as &[&str],
        ),
        file(
            "topicQueueMapping.json",
            "topic_queue_mapping",
            r#"{
  "topicQueueMappingInfoMap": {
    "OrderPaid": {
      "topic": "OrderPaid", "scope": "__global__", "totalQueues": 2, "bname": "broker-a", "epoch": 100, "dirty": false,
      "currIdMap": {"0": 1},
      "hostedQueues": {"1": [{"gen": 0, "queueId": 1, "bname": "broker-a", "logicOffset": 0, "startOffset": 0,
        "endOffset": -1, "timeOfStart": -1, "timeOfEnd": -1}]}
    }
  },
  "dataVersion": {"stateVersion": 0, "timestamp": 1700000000000, "counter": 3}
}"#
            .to_owned(),
            (r#""totalQueues": 2"#, r#""totalQueues": "2""#),
            &[r#""totalQueues": 2"#, r#""epoch": 100"#],
        ),
        file(
            "consumerOffset.json",
            "consumer_offset",
            r#"{
  "dataVersion": {"stateVersion": 0, "timestamp": 1700000000000, "counter": 3},
  "offsetTable": {"OrderPaid@GID_billing": {"0": 4211, "1": 4198}},
  "resetOffsetTable": {}, "pullOffsetTable": {}, "processedPullOffsetTable": {}
}"#
            .to_owned(),
            (r#""1": 4198"#, r#""1": "4198""#),
            &["4211", "4198"],
        ),
        file(
            "subscriptionGroup.json",
            "subscription_group",
            r#"{
  "subscriptionGroupTable": {
    "GID_billing": {
      "groupName": "GID_billing", "consumeEnable": true, "consumeFromMinEnable": true, "consumeBroadcastEnable": true,
      "consumeMessageOrderly": false, "retryQueueNums": 1, "retryMaxTimes": 3,
      "groupRetryPolicy": {"type": "CUSTOMIZED", "exponentialRetryPolicy": null, "customizedRetryPolicy": null},
      "brokerId": 0, "whichBrokerWhenConsumeSlowly": 1, "notifyConsumerIdsChangedEnable": true, "groupSysFlag": 0,
      "consumeTimeoutMinute": 15, "subscriptionDataSet": null, "attributes": {}
    }
  },
  "forbiddenTable": {"GID_billing": {"OrderPaid": 1}},
  "dataVersion": {"stateVersion": 0, "timestamp": 1700000000000, "counter": 3}
}"#
            .to_owned(),
            (r#""retryMaxTimes": 3"#, r#""retryMaxTimes": "3""#),
            &[r#""retryMaxTimes": 3"#, r#""OrderPaid": 1"#],
        ),
        file(
            "consumerFilter.json",
            "consumer_filter",
            format!(
                r#"{{
  "filterDataByTopic": {{
    "OrderPaid": {{
      "topic": "OrderPaid",
      "filterDataMap": {{
        "GID_billing": {{
          "consumerGroup": "GID_billing", "topic": "OrderPaid", "expression": "a > 5", "expressionType": "SQL92",
          "bornTime": {now}, "deadTime": 0, "bloomFilterData": {{"bitPos": [84, 95, 19], "bitNum": 112}},
          "clientVersion": 1000
        }}
      }}
    }}
  }}
}}"#
            ),
            (r#""clientVersion": 1000"#, r#""clientVersion": "1000""#),
            &[r#""a > 5""#],
        ),
        file(
            "consumerOrderInfo.json",
            "consumer_order_info",
            format!(
                r#"{{
  "table": {{
    "OrderPaid@GID_billing": {{
      "0": {{"popTime": {now}, "i": 600000, "o": [5, 1, 2], "ot": {{}}, "oc": {{}}, "l": {now}, "cm": 1, "a": "attempt-1"}}
    }}
  }}
}}"#
            ),
            (r#""cm": 1"#, r#""cm": "1""#),
            &["attempt-1"],
        ),
        file(
            "messageRequestMode.json",
            "message_request_mode",
            r#"{
  "OrderPaid": {
    "GID_billing": {"topic": "OrderPaid", "consumerGroup": "GID_billing", "mode": "POP", "popShareQueueNum": 2}
  }
}"#
            .to_owned(),
            (r#""popShareQueueNum": 2"#, r#""popShareQueueNum": "2""#),
            &[r#""popShareQueueNum": 2"#],
        ),
        file(
            "delayOffset.json",
            "schedule_message",
            r#"{
  "offsetTable": {"3": 991, "5": 1205},
  "dataVersion": {"stateVersion": 0, "timestamp": 1700000000000, "counter": 3}
}"#
            .to_owned(),
            (r#""5": 1205"#, r#""5": "1205""#),
            // The message store of these tests is empty, so a loaded offset is corrected to zero.
            &[r#""3":"#, r#""5":"#],
        ),
    ]
}

fn runtime_at(root: &Path, label: &str) -> BrokerRuntime {
    let broker_config = Arc::new(BrokerConfig {
        store_path_root_dir: root.to_string_lossy().into_owned().into(),
        auth_config_path: root.join("auth.json").to_string_lossy().into_owned().into(),
        ..BrokerConfig::default()
    });
    let message_store_config = Arc::new(MessageStoreConfig {
        store_path_root_dir: root.to_string_lossy().into_owned().into(),
        ha_listen_port: allocate_broker_runtime_test_port() as usize,
        mapped_file_size_commit_log: TEST_COMMIT_LOG_FILE_SIZE,
        ..MessageStoreConfig::default()
    });
    BrokerRuntime::new_with_service_context(
        broker_config,
        message_store_config,
        crate::test_service_context(format!("damaged-metadata.{label}")),
    )
}

fn config_directory(root: &Path) -> PathBuf {
    let directory = root.join("config");
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

/// The text of every file. Files that are no text, such as check points, are only compared.
fn directory_content(directory: &Path) -> BTreeMap<String, String> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                String::from_utf8_lossy(&std::fs::read(entry.path()).unwrap()).into_owned(),
            )
        })
        .collect()
}

/// Names of the files that were set aside because `name` was damaged.
fn set_aside(files: &BTreeMap<String, String>, name: &str) -> Vec<String> {
    let prefix = format!("{name}.corrupt-");
    files.keys().filter(|file| file.starts_with(&prefix)).cloned().collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_without_a_readable_copy_fails_and_changes_no_metadata_file() {
    for damage in DAMAGES {
        for (index, damaged) in metadata_files().iter().enumerate() {
            let label = format!("{}-{damage:?}", damaged.name);
            let temp = tempfile::tempdir().unwrap();
            let directory = config_directory(temp.path());
            for file in metadata_files() {
                std::fs::write(directory.join(file.name), &file.content).unwrap();
            }
            std::fs::write(directory.join(damaged.name), damaged.damaged(damage)).unwrap();
            // Every second case has no backup at all.
            if index % 2 == 0 {
                let backup = format!("{}.bak", damaged.name);
                std::fs::write(directory.join(backup), damaged.damaged(Damage::Truncated)).unwrap();
            }
            let before = directory_content(&directory);

            let mut runtime = runtime_at(temp.path(), &label);
            let cause = runtime.initialize().await.expect_err(&label);
            assert_eq!(cause.component(), Some(damaged.component), "{label}");
            let error = runtime.rollback_startup(cause).await;
            assert!(error.rollback_cause().is_some(), "{label}");

            let after = directory_content(&directory);
            for name in [damaged.name.to_owned(), format!("{}.bak", damaged.name)] {
                assert_eq!(before.get(&name), after.get(&name), "{label}: {name}");
            }
            // The files that were read before the failure may be saved again, but lose nothing.
            for file in metadata_files() {
                assert_eq!(set_aside(&after, file.name), Vec::<String>::new(), "{label}");
                if file.name != damaged.name {
                    let saved = &after[file.name];
                    for kept in file.kept {
                        assert!(saved.contains(kept), "{label}: {} lost {kept}: {saved}", file.name);
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_files_are_set_aside_and_the_backups_survive_two_saves() {
    for damage in DAMAGES {
        let temp = tempfile::tempdir().unwrap();
        let directory = config_directory(temp.path());
        for file in metadata_files() {
            std::fs::write(directory.join(file.name), file.damaged(damage)).unwrap();
            std::fs::write(directory.join(format!("{}.bak", file.name)), &file.content).unwrap();
        }

        for round in 0..2 {
            let mut runtime = runtime_at(temp.path(), &format!("recover-{damage:?}-{round}"));
            runtime
                .initialize()
                .await
                .unwrap_or_else(|error| panic!("{damage:?} {round}: {error:?}"));
            runtime.shutdown_basic_service().await;
        }

        let files = directory_content(&directory);
        for file in metadata_files() {
            let aside = set_aside(&files, file.name);
            assert_eq!(aside.len(), 1, "{damage:?} {}: {:?}", file.name, files.keys());
            if !["consumerFilter.json", "consumerOrderInfo.json"].contains(&file.name) {
                assert_eq!(files[&aside[0]], file.damaged(damage), "{damage:?} {}", file.name);
            }
            // The request modes are only written when a client changes them.
            let backup = &files[&format!("{}.bak", file.name)];
            let saved = files.get(file.name).unwrap_or(backup);
            for kept in file.kept {
                assert!(saved.contains(kept), "{damage:?} {} lost {kept}: {saved}", file.name);
                assert!(
                    backup.contains(kept),
                    "{damage:?} {}.bak lost {kept}: {backup}",
                    file.name
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_decode_changes_no_table() {
    let temp = tempfile::tempdir().unwrap();
    let directory = config_directory(temp.path());
    for file in metadata_files() {
        std::fs::write(directory.join(file.name), &file.content).unwrap();
    }
    let mut runtime = runtime_at(temp.path(), "failed-decode");
    runtime.initialize().await.expect("valid files should load");
    {
        let state = &runtime.composition.state;
        let managers: [&dyn ConfigManager; 8] = [
            state.topic_config_manager(),
            state.topic_queue_mapping_manager(),
            state.consumer_offset_manager(),
            state.subscription_group_manager(),
            state.consumer_filter_manager(),
            state.consumer_order_info_manager(),
            &state.message_request_mode_manager,
            state.schedule_message_service().as_ref(),
        ];
        for (file, manager) in metadata_files().iter().zip(managers) {
            assert_eq!(manager.load_state().component(), file.component);
            let content = || serde_json::from_str::<serde_json::Value>(&manager.encode_pretty(true)).unwrap();
            let before = content();
            for damage in DAMAGES {
                let error = manager.decode(&file.damaged(damage)).expect_err(file.name);
                assert!(error.line() > 1, "{}: {error}", file.name);
                assert_eq!(content(), before, "{damage:?} {}", file.name);
            }
        }
    }
    runtime.shutdown_basic_service().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_start_creates_the_metadata_files() {
    let temp = tempfile::tempdir().unwrap();
    let directory = config_directory(temp.path());
    let mut runtime = runtime_at(temp.path(), "first-start");
    runtime.initialize().await.expect("a first start has no files to read");
    runtime.shutdown_basic_service().await;

    let files = directory_content(&directory);
    for file in metadata_files() {
        // The request modes are only written when a client changes them.
        let expected = file.name != "messageRequestMode.json";
        assert_eq!(
            files.contains_key(file.name),
            expected,
            "{}: {:?}",
            file.name,
            files.keys()
        );
    }
}

/// The fixtures were written by the managers of Apache RocketMQ 5.5.0. Java leaves integer map
/// keys unquoted, omits null fields and names some fields differently.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_written_by_java_is_loaded() {
    let temp = tempfile::tempdir().unwrap();
    let directory = config_directory(temp.path());
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/java_metadata");
    for file in metadata_files() {
        std::fs::copy(fixtures.join(file.name), directory.join(file.name)).unwrap();
    }

    let mut runtime = runtime_at(temp.path(), "java-files");
    runtime.initialize().await.expect("files written by Java should load");
    {
        let state = &runtime.composition.state;
        let (topic, group) = (CheetahString::from(TOPIC), CheetahString::from(GROUP));
        let topic_config = state.topic_config_manager().select_topic_config(&topic).unwrap();
        assert_eq!(topic_config.read_queue_nums, 8);
        assert_eq!(state.consumer_offset_manager().query_offset(&group, &topic, 0), 4211);
        let groups = state.subscription_group_manager();
        assert_eq!(
            groups.find_subscription_group_config(&group).unwrap().retry_max_times(),
            3
        );
        assert!(groups.is_forbidden(GROUP, TOPIC, 0));
        let mapping = state
            .topic_queue_mapping_manager()
            .get_topic_queue_mapping("OrderStatic")
            .unwrap();
        assert_eq!(mapping.hosted_queues.as_ref().unwrap()[&0][0].queue_id, 1);
        let filter = state
            .consumer_filter_manager()
            .get_consumer_filter_data(&topic, &CheetahString::from("GID_sql"));
        assert!(filter.is_some());
        let order = serde_json::to_string(&*state.consumer_order_info_manager().consumer_order_info_wrapper.lock());
        assert!(order.unwrap().contains("attempt-1"));
        let schedule = state.schedule_message_service().encode_pretty(false);
        // The message store is empty, so the loaded offsets are corrected to zero.
        assert!(
            schedule.contains(r#""3":0"#) && schedule.contains(r#""5":0"#),
            "{schedule}"
        );
    }
    runtime.shutdown_basic_service().await;
}
