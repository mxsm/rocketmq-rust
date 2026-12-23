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

use std::path::Path;

use bytes::Bytes;
use rocketmq_runtime::RuntimeContext;

use super::*;
use crate::{file::ConsumeQueueUnit, TieredIndexEntry};

const NS: &str = "161c08ff_TieredStorageDailyTest/BrokerName";
const LOG: &str = "topicName/2/COMMIT_LOG/cfcd208400000000000000000000";
const OLD: &str = "topicName/2/commitlog/00000000000000000000";

fn broker(local: &Path, root: Option<&Path>, name: &str, legacy: bool) -> TieredStore {
    let config: TieredStoreConfig = serde_json::from_value(serde_json::json!({
        "storePathRootDir": local,
        "tieredStoreFilePath": root,
        "tieredLayout": if legacy { "legacy" } else { "v2" },
        "indexFileMaxHashSlotNum": 16,
        "indexFileMaxIndexNum": 2,
        "deleteFileEnable": false
    }))
    .unwrap();
    let factory = BuiltinTieredStoreProviderFactory::select(&config).unwrap();
    let plan = TieredProviderOpenPlan::try_new(config, factory).unwrap();
    TieredStore::new_planned_with_identity(
        plan,
        TieredStoreIdentity {
            cluster_name: "TieredStorageDailyTest".into(),
            broker_name: name.into(),
        },
        TieredStoreMetricsRecorder::noop(),
        RuntimeContext::from_current("layout").root_group().clone(),
    )
    .unwrap()
}

async fn write(store: &TieredStore, id: i32, body: &'static [u8]) {
    let file = store.flat_file_store.get_or_create("topicName".into(), id).unwrap();
    let stamp = 1000 + i64::from(id);
    let position = file.append_commit_log(Bytes::from_static(body), stamp).await.unwrap();
    file.append_consume_queue(
        0,
        ConsumeQueueUnit {
            commit_log_offset: position as i64,
            size: body.len() as i32,
            tags_code: 0,
        },
        stamp,
    )
    .await
    .unwrap();
    file.commit().await.unwrap();
    store
        .flat_file_store
        .append_index_fixture(&[TieredIndexEntry {
            topic: "topicName".into(),
            key: format!("key-{id}"),
            queue_id: id,
            queue_offset: 0,
            commit_log_offset: position,
            message_size: body.len(),
            store_timestamp: stamp,
        }])
        .await
        .unwrap();
    store.metadata_store.flush().await.unwrap();
}

async fn check(store: &TieredStore, id: i32, body: &[u8]) {
    let file = store.flat_file_store.get("topicName", id).unwrap();
    assert_eq!(file.read_message_by_queue_offset(0).await.unwrap().unwrap(), body);
    let hits = store
        .flat_file_store
        .query_index_entries("topicName", &format!("key-{id}"), 10, 0, i64::MAX)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!((hits[0].queue_id, hits[0].queue_offset), (id, 0));
}

#[tokio::test]
async fn layout_shared_root_isolates_two_brokers_even_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let shared = root.path().join("shared");
    for (broker_name, body) in [("BrokerName", b"first".as_slice()), ("B", b"second")] {
        let store = broker(root.path(), Some(&shared), broker_name, false);
        store.load().await.unwrap();
        assert_eq!(store.consume_queue_min_offset("topicName", 2), None);
        write(&store, 2, body).await;
        store.shutdown().await.unwrap();
    }
    for (name, body) in [("B", b"second".as_slice()), ("BrokerName", b"first")] {
        let store = broker(root.path(), Some(&shared), name, false);
        store.load().await.unwrap();
        check(&store, 2, body).await;
        store.shutdown().await.unwrap();
    }
    assert_eq!(std::fs::read(shared.join(NS).join(LOG)).unwrap(), b"first");
}

#[tokio::test]
async fn layout_new_installation_uses_tiered_subdirectory() {
    let root = tempfile::tempdir().unwrap();
    let store = broker(root.path(), None, "BrokerName", false);
    store.load().await.unwrap();
    write(&store, 2, b"fresh").await;
    store.shutdown().await.unwrap();
    assert!(root.path().join("tiered").join(NS).join(LOG).is_file());
    assert!(!root.path().join(OLD).exists());
}

async fn seed(local: &Path) {
    let store = broker(local, None, "BrokerName", true);
    store.load().await.unwrap();
    for id in [2, 3, 4] {
        write(&store, id, b"history").await;
    }
    store.shutdown().await.unwrap();
    assert!(local.join(OLD).is_file());
    assert!(!local.join(NS).exists());
}

#[tokio::test]
async fn layout_legacy_migrates_all_queues_and_indexes_under_original_root() {
    let root = tempfile::tempdir().unwrap();
    seed(root.path()).await;
    for _ in 0..2 {
        let store = broker(root.path(), None, "BrokerName", false);
        store.load().await.unwrap();
        for id in [2, 3, 4] {
            check(&store, id, b"history").await;
        }
        store.shutdown().await.unwrap();
        assert!(root.path().join(NS).join(LOG).is_file());
        assert!(!root.path().join(OLD).exists());
        assert!(root.path().join(NS).join("rmq_sys_INDEX/0/INDEX").is_dir());
    }
}

#[tokio::test]
async fn layout_restarts_after_every_migration_boundary() {
    use std::sync::atomic::Ordering;

    let mut interrupted = 0;
    for stop in 1..=50 {
        let root = tempfile::tempdir().unwrap();
        let local = root.path();
        seed(local).await;
        let journal = local.join("config/tiered-layout-migration.journal");
        let migrating = broker(local, None, "BrokerName", false);
        migrating
            .layout
            .as_ref()
            .unwrap()
            .interrupt
            .store(stop, Ordering::Relaxed);
        if migrating.load().await.is_ok() {
            migrating.shutdown().await.unwrap();
            assert!(!journal.exists());
            break;
        }
        assert!(journal.is_file(), "missing journal at step {stop}");
        interrupted += 1;
        drop(migrating);
        let reopened = broker(local, None, "BrokerName", false);
        reopened.load().await.unwrap();
        assert!(!journal.exists());
        let snapshot = reopened.tiered_state_root().join("config/tieredStoreMetadata.json");
        let json: serde_json::Value = serde_json::from_slice(&std::fs::read(snapshot).unwrap()).unwrap();
        assert_eq!(json["version"], 3);
        assert_eq!(reopened.tiered_data_root().unwrap(), local.join(NS));
        for id in [2, 3, 4] {
            check(&reopened, id, b"history").await;
        }
        reopened.shutdown().await.unwrap();
    }
    // Plan + three queues (move, CL/CQ names and files, sync) +
    // sealed index + active index + checkpoint + version publication.
    assert_eq!(interrupted, 23);
}

#[tokio::test]
async fn layout_rejects_collisions_and_corrupt_metadata_before_moving_any_queue() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path();
    seed(local).await;
    let target = local.join(NS).join(LOG);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, b"other").unwrap();
    let store = broker(local, None, "BrokerName", false);
    assert!(store.load().await.is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"other");
    assert_eq!(std::fs::read(local.join(OLD)).unwrap(), b"history");

    let other = tempfile::tempdir().unwrap();
    seed(other.path()).await;
    std::fs::write(other.path().join("config/tieredStoreMetadata.json"), b"{").unwrap();
    let store = broker(other.path(), None, "BrokerName", false);
    assert!(store.load().await.is_err());
    assert!(other.path().join(OLD).is_file());
    assert!(!other.path().join(NS).exists());
}

#[tokio::test]
async fn layout_legacy_is_an_explicit_opt_out_and_explicit_destination_is_honored() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path();
    seed(local).await;
    let legacy = broker(local, None, "BrokerName", true);
    legacy.load().await.unwrap();
    check(&legacy, 3, b"history").await;
    legacy.shutdown().await.unwrap();
    assert!(local.join(OLD).is_file());
    let shared = local.join("shared");
    let current = broker(local, Some(&shared), "BrokerName", false);
    current.load().await.unwrap();
    assert_eq!(current.tiered_data_root().unwrap(), shared.join(NS));
    assert_eq!(current.config().store_path_root_dir, local);
    assert!(shared.join(NS).join(LOG).is_file());
    for id in [2, 3, 4] {
        check(&current, id, b"history").await;
    }
    current.shutdown().await.unwrap();
}

#[tokio::test]
async fn layout_recovers_unsnapshotted_queues_and_leaves_native_index_files_in_place() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path();
    let legacy = broker(local, None, "BrokerName", true);
    legacy.load().await.unwrap();
    write(&legacy, 2, b"history").await;
    legacy.shutdown().await.unwrap();
    std::fs::remove_file(local.join("config/tieredStoreMetadata.json")).unwrap();
    std::fs::create_dir_all(local.join("index")).unwrap();
    let native = local.join("index/20260218101010123");
    std::fs::write(&native, b"local").unwrap();
    let store = broker(local, None, "BrokerName", false);
    store.load().await.unwrap();
    check(&store, 2, b"history").await;
    assert_eq!(std::fs::read(native).unwrap(), b"local");
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn layout_accepts_empty_v1_objects_and_rejects_future_versions() {
    let root = tempfile::tempdir().unwrap();
    seed(root.path()).await;
    let old = root.path().join("config/tieredStoreMetadata.json");
    std::fs::write(&old, br#"{"version":99}"#).unwrap();
    let future = broker(root.path(), None, "BrokerName", false);
    assert!(future.load().await.is_err());
    assert!(root.path().join(OLD).is_file());
    std::fs::write(old, b"{}").unwrap();
    let valid = broker(root.path(), None, "BrokerName", false);
    valid.load().await.unwrap();
    for id in [2, 3, 4] {
        assert_eq!(valid.consume_queue_min_offset("topicName", id), Some(0));
    }
    valid.shutdown().await.unwrap();
}

#[tokio::test]
async fn layout_refuses_to_move_unrecognized_files_inside_a_queue() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path();
    seed(local).await;
    let foreign = local.join("topicName/3/commitlog/local-data");
    std::fs::write(&foreign, b"keep").unwrap();
    assert!(broker(local, None, "BrokerName", false).load().await.is_err());
    assert_eq!(std::fs::read(foreign).unwrap(), b"keep");
    assert!(local.join(OLD).is_file());
}

#[cfg(unix)]
#[tokio::test]
async fn layout_rejects_symlinks_in_queue_segments_and_destination_paths() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let local = root.path();
    seed(local).await;
    let unrelated = local.join("unrelated");
    std::fs::create_dir(&unrelated).unwrap();
    let link = local.join("topicName/3/commitlog/00000000000000000001");
    symlink(&unrelated, &link).unwrap();
    assert!(broker(local, None, "BrokerName", false).load().await.is_err());
    assert!(local.join(OLD).is_file());
    std::fs::remove_file(link).unwrap();
    let shared = local.join("shared");
    std::fs::create_dir(&shared).unwrap();
    symlink(&unrelated, shared.join("161c08ff_TieredStorageDailyTest")).unwrap();
    assert!(broker(local, Some(&shared), "BrokerName", false).load().await.is_err());
    assert!(local.join(OLD).is_file());
    assert_eq!(std::fs::read_dir(unrelated).unwrap().count(), 0);
}
