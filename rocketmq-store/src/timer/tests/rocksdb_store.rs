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

//! Timer calls that `MessageStore` passes through the RocksDB store to the local store it wraps.

use std::path::Path;
use std::sync::Arc;

use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store_api::TimerRecallRegistration;
use rocketmq_store_api::TimerRecallStatus;
use rocketmq_store_api::TimerStoreMode;
use tempfile::tempdir;

use crate::base::message_store_engine::MessageStoreEngine;
use crate::timer::native::NativeTimerService;
use crate::MessageStore;
use crate::MessageStoreConfig;
use crate::RocksDBMessageStore;
use crate::StoreRuntimeConfig;
use crate::StoreType;

/// Opens a RocksDB store under `root` whose timer settings `configure` adjusts.
async fn open(root: &Path, configure: impl FnOnce(&mut MessageStoreConfig)) -> MessageStore {
    let mut config = MessageStoreConfig {
        store_path_root_dir: CheetahString::from_string(root.to_string_lossy().into_owned()),
        store_type: StoreType::RocksDB,
        ha_listen_port: 0,
        ..MessageStoreConfig::default()
    };
    configure(&mut config);
    let store = RocksDBMessageStore::try_new(
        Arc::new(config),
        rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
            .expect("valid test policy"),
        Arc::new(StoreRuntimeConfig::default()),
        Arc::new(DashMap::new()),
        None,
        false,
        crate::runtime::test_service_context("rocksdb-timer-test"),
    )
    .expect("create a RocksDB timer test store")
    .expect("the test store configuration is valid");
    let mut store = MessageStore::rocksdb(store);
    store.init().await.expect("initialize the RocksDB store");
    assert!(store.load().await, "load the RocksDB store");
    store
}

async fn open_native(root: &Path) -> MessageStore {
    open(root, |config| config.timer_store_mode = TimerStoreMode::Native).await
}

fn native_timer(store: &MessageStore) -> Arc<NativeTimerService> {
    let MessageStore::RocksDBStore(store) = store else {
        panic!("the test store is a RocksDB store");
    };
    store
        .local_file_store()
        .native_timer()
        .cloned()
        .expect("the native engine runs")
}

#[tokio::test]
async fn native_recalls_are_registered_and_withdrawn() {
    let root = tempdir().unwrap();
    let mut store = open_native(root.path()).await;
    let native_timer = native_timer(&store);
    let registration = TimerRecallRegistration {
        key: "timer-key".to_owned(),
        generation: 0,
        deliver_ms: current_millis() as i64 + 60_000,
    };

    assert_eq!(
        store.register_native_timer_recall(&registration).unwrap(),
        TimerRecallStatus::Cancelled
    );
    assert_eq!(native_timer.engine().counts().recalls, 1);

    store.withdraw_native_timer_recall(&registration);
    assert_eq!(native_timer.engine().counts().recalls, 0);
    drop(native_timer);
    store.shutdown().await;
}

#[tokio::test]
async fn controller_terms_become_native_delivery_epochs() {
    let root = tempdir().unwrap();
    let mut store = open_native(root.path()).await;
    let native_timer = native_timer(&store);

    assert!(store.sync_broker_role_with_term(BrokerRole::Slave, 7).unwrap());
    assert_eq!(native_timer.delivery_epoch(), 7);
    assert!(store.sync_broker_role_with_term(BrokerRole::SyncMaster, 9).unwrap());
    assert_eq!(native_timer.delivery_epoch(), 9);
    // Elected again: the role stays the same and only the term moves.
    assert!(store.sync_broker_role_with_term(BrokerRole::SyncMaster, 12).unwrap());
    assert_eq!(native_timer.delivery_epoch(), 12);
    drop(native_timer);
    store.shutdown().await;
}

#[cfg(feature = "extended_timeline")]
#[tokio::test]
async fn extended_recalls_and_role_changes_reach_the_extended_timeline() {
    use rocketmq_store_api::TimerRecallRequest;

    let root = tempdir().unwrap();
    let mut store = open(root.path(), |config| {
        config.timer_wheel_enable = false;
        config.timer_store_mode = TimerStoreMode::ExtendedTimeline;
        config.timer_extended_admission_enable = true;
        config.timer_extended_activation_epoch = 7;
        config.timer_extended_admission_horizon_days = 3;
        config.timer_store_config.minimum_free_bytes = 1;
        config.timer_store_config.minimum_free_ratio_basis_points = 1;
    })
    .await;
    store.start().await.expect("start the RocksDB store");
    let role_epoch = |store: &MessageStore| store.get_runtime_info()["timerExtendedRoleEpoch"].clone();

    // The timeline looked the timer up; a store without one answers `Unsupported`.
    assert_eq!(
        store
            .recall_extended_timer(&TimerRecallRequest {
                topic: "topic".to_owned(),
                unique_key: "absent".to_owned(),
            })
            .unwrap(),
        TimerRecallStatus::NotFound
    );

    assert!(store.sync_broker_role_with_term(BrokerRole::Slave, 20).unwrap());
    assert_eq!(role_epoch(&store), "20");
    // No timer snapshot is installed, so the promotion is refused and the refusal is returned.
    assert!(!store.sync_broker_role_with_term(BrokerRole::SyncMaster, 21).unwrap());
    assert_eq!(role_epoch(&store), "20");
    store.shutdown().await;
}
