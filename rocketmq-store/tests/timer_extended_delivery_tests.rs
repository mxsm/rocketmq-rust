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

#![cfg(feature = "extended_timeline")]

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_protocol::message::frame::FrameView;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::BrokerAdminStore;
use rocketmq_store::BrokerReadStore;
use rocketmq_store::BrokerReplicationStore;
use rocketmq_store::BrokerStorePort;
use rocketmq_store::BrokerWriteStore;
use rocketmq_store::LocalFileMessageStore;
use rocketmq_store::MessageStoreConfig;
use rocketmq_store::StoreRuntimeConfig;
use rocketmq_store::TIMER_OUT_MS;
use rocketmq_store::TIMER_TOPIC;
use rocketmq_store_api::TimerEngineId;
use rocketmq_store_api::TimerStoreMode;
use rocketmq_store_api::EXTENDED_TIMELINE_FORMAT_VERSION;
use tempfile::TempDir;

const REAL_TOPIC: &str = "extended-delivery-real-topic";
const DELIVERY_TOKEN: &str = "R:1:delivery-contract:0";

fn service_context() -> ChildServiceContext {
    static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
    OWNER
        .get_or_init(|| {
            RuntimeOwner::plan(RuntimeConfig::server_default("timer-extended-delivery"))
                .expect("test runtime configuration is valid")
                .build()
                .expect("timer delivery test runtime")
        })
        .root_context()
        .component("timer-extended-delivery-store")
}

fn new_formal_store(root: &TempDir) -> LocalFileMessageStore {
    new_formal_store_with_scheduler_interval(root, 10)
}

fn new_formal_store_with_scheduler_interval(root: &TempDir, scheduler_interval_ms: u64) -> LocalFileMessageStore {
    let mut config = MessageStoreConfig {
        store_path_root_dir: root.path().to_string_lossy().into_owned().into(),
        read_uncommitted: true,
        timer_wheel_enable: false,
        timer_store_mode: TimerStoreMode::ExtendedTimeline,
        timer_extended_shadow_enable: false,
        timer_extended_admission_enable: true,
        timer_extended_activation_epoch: 7,
        timer_extended_admission_horizon_days: 3,
        duplication_enable: true,
        mapped_file_size_commit_log: 4096,
        mapped_file_size_consume_queue: 200,
        ..MessageStoreConfig::default()
    };
    config.timer_store_config.scheduler_interval_ms = scheduler_interval_ms;
    config.timer_store_config.materialize_batch_messages = 8;
    config.timer_store_config.due_scan_messages = 8;
    config.timer_store_config.minimum_free_bytes = 1;
    config.timer_store_config.minimum_free_ratio_basis_points = 1;

    let topics = Arc::new(DashMap::new());
    topics.insert(
        CheetahString::from_static_str(TIMER_TOPIC),
        Arc::new(TopicConfig::default()),
    );
    topics.insert(
        CheetahString::from_static_str(REAL_TOPIC),
        Arc::new(TopicConfig::default()),
    );
    let mut store = LocalFileMessageStore::new(
        Arc::new(config),
        rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
            .expect("valid test policy"),
        Arc::new(StoreRuntimeConfig::default()),
        topics,
        None,
        false,
        service_context(),
    )
    .expect("create Extended Timeline delivery Store")
    .expect("test Timer Store configuration is valid");
    store.wire_owned_root_dependencies().expect("wire formal timeline");
    store
}

fn canonical_timer(deliver_at_ms: i64) -> AppendMessage {
    let mut message = Message::default();
    message.set_topic(CheetahString::from_static_str(TIMER_TOPIC));
    message.set_body(Some(Bytes::from_static(b"formal-long-horizon-payload")));
    for (key, value) in [
        (MessageConst::PROPERTY_REAL_TOPIC, REAL_TOPIC.to_owned()),
        ("OrderId", "A-17".to_owned()),
        (MessageConst::PROPERTY_REAL_QUEUE_ID, "0".to_owned()),
        (TIMER_OUT_MS, deliver_at_ms.to_string()),
        (
            MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS,
            deliver_at_ms.to_string(),
        ),
        (
            MessageConst::TIMER_ENGINE_TYPE,
            TimerEngineId::ExtendedTimeline.as_str().to_owned(),
        ),
        (
            MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
            EXTENDED_TIMELINE_FORMAT_VERSION.to_string(),
        ),
        (MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT, "7".to_owned()),
        (MessageConst::PROPERTY_TIMER_GENERATION, "0".to_owned()),
        (MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN, DELIVERY_TOKEN.to_owned()),
    ] {
        message.put_property(key, value).unwrap();
    }
    AppendMessage::from_request(message, Default::default()).unwrap()
}

#[tokio::test]
async fn timer_delivery_is_not_early_and_preserves_the_admission_token() {
    let root = TempDir::new().expect("temporary store root");
    let mut store = new_formal_store(&root);
    store.init().await.expect("initialize formal store");
    assert!(store.load().await, "load formal store");
    store.start().await.expect("start formal store");

    let deliver_at_ms = current_millis() as i64 + 1_500;
    assert!(store.append_message(canonical_timer(deliver_at_ms)).await.is_ok());
    store.reput_once().await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    store.reput_once().await;
    assert_eq!(
        store.get_max_offset_in_queue(&CheetahString::from_static_str(REAL_TOPIC), 0),
        0,
        "formal delivery must not publish before the absolute deadline"
    );

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        store.reput_once().await;
        if store.get_max_offset_in_queue(&CheetahString::from_static_str(REAL_TOPIC), 0) == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "formal timer was not delivered; runtime={:?}",
            store.get_runtime_info()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let result = store
        .get_message(
            &CheetahString::from_static_str("delivery-contract-group"),
            &CheetahString::from_static_str(REAL_TOPIC),
            0,
            0,
            1,
            None,
        )
        .await
        .expect("final real-topic message");
    assert_eq!(result.message_count(), 1);
    let bytes = result.message_mapped_list()[0].get_bytes().expect("final frame bytes");
    let delivered = FrameView::parse(&bytes)
        .and_then(|view| view.materialize(Default::default()))
        .expect("decode final message");
    assert_eq!(delivered.topic(), REAL_TOPIC);
    assert_eq!(delivered.property("OrderId"), Some("A-17"));
    for removed in [
        MessageConst::PROPERTY_REAL_TOPIC,
        MessageConst::PROPERTY_REAL_QUEUE_ID,
        TIMER_OUT_MS,
    ] {
        assert_eq!(delivered.property(removed), None, "{removed}");
    }
    assert_eq!(
        delivered.body.as_deref(),
        Some(b"formal-long-horizon-payload".as_slice())
    );
    assert_eq!(
        delivered.property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN),
        Some(DELIVERY_TOKEN)
    );
    let dequeue_time = delivered
        .property(MessageConst::PROPERTY_TIMER_DEQUEUE_MS)
        .and_then(|value| value.parse::<i64>().ok())
        .expect("final dequeue timestamp");
    assert!(dequeue_time >= deliver_at_ms);

    // Reput can expose the final message before the completion reconciler has replayed it.
    // Promotion requires both replay streams to have caught up.
    let final_end = store.get_max_phy_offset();
    loop {
        let runtime = store.get_runtime_info();
        let cursor = runtime
            .get("timerExtendedCompletionPhysicalCursor")
            .and_then(|value| value.parse::<i64>().ok());
        let lag = runtime.get("timerExtendedMaterializationLag").map(String::as_str);
        if cursor.is_some_and(|offset| offset >= final_end) && lag == Some("0") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timer replay did not reach {final_end}, completion cursor={cursor:?}, materialization lag={lag:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let snapshot = store
        .create_extended_timer_snapshot()
        .expect("create consistent Extended snapshot")
        .expect("snapshot is promotable");
    snapshot.validate().expect("validate Extended snapshot manifest");
    assert_eq!(snapshot.completion_physical_cursor, final_end);
    let installed_generation = store
        .get_runtime_info()
        .get("timerExtendedInstalledSnapshotGeneration")
        .and_then(|value| value.parse::<u64>().ok())
        .expect("installed snapshot generation metric");
    assert_eq!(installed_generation, snapshot.generation);
    store
        .release_extended_timer_snapshot(&snapshot)
        .expect("release replicated snapshot pin");

    let demotion_accepted = store
        .sync_broker_role_with_term(BrokerRole::Slave, 10)
        .expect("persist demotion fence");
    assert!(demotion_accepted, "store rejected demotion");
    assert_eq!(
        store
            .get_runtime_info()
            .get("timerExtendedAdmissionActive")
            .map(String::as_str),
        Some("false")
    );
    let promotion_accepted = store
        .sync_broker_role_with_term(BrokerRole::SyncMaster, 11)
        .expect("persist promotion epoch");
    assert!(promotion_accepted, "store rejected promotion of a caught-up member");
    let promoted = store.get_runtime_info();
    assert_eq!(
        promoted.get("timerExtendedAdmissionActive").map(String::as_str),
        Some("true")
    );
    assert!(promoted
        .get("timerExtendedRoleEpoch")
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|epoch| epoch >= 11));

    store.shutdown().await;
}

#[tokio::test]
async fn admission_charges_unmaterialized_sources_their_commit_log_size() {
    let root = TempDir::new().expect("temporary store root");
    // With a one-minute interval the materializer runs only at start-up, so the whole burst
    // stays unmaterialized while it is admitted.
    let mut store = new_formal_store_with_scheduler_interval(&root, 60_000);
    store.init().await.expect("initialize formal store");
    assert!(store.load().await, "load formal store");
    store.start().await.expect("start formal store");

    let deliver_at_ms = current_millis() as i64 + 600_000;
    for sent in 0..1_100 {
        let result = store.append_message(canonical_timer(deliver_at_ms)).await;
        assert!(
            result.is_ok(),
            "message {sent} was rejected with {:?}",
            result.put_message_status()
        );
        store.reput_once().await;
    }
    let lag = store
        .get_runtime_info()
        .get("timerExtendedMaterializationLag")
        .and_then(|lag| lag.parse::<u64>().ok())
        .expect("materialization lag metric");
    assert!(lag >= 1_024, "the burst must stay unmaterialized, lag={lag}");

    store.shutdown().await;
}

#[tokio::test]
async fn canary_horizon_rejects_a_message_supported_by_the_physical_format() {
    let root = TempDir::new().expect("temporary store root");
    let mut store = new_formal_store(&root);
    store.init().await.expect("initialize formal store");
    assert!(store.load().await, "load formal store");
    store.start().await.expect("start formal store");

    let four_days_ms = 4 * 86_400_000;
    let result = store
        .append_message(canonical_timer(current_millis() as i64 + four_days_ms))
        .await;
    assert!(!result.is_ok(), "the 3-day canary horizon must bound new admissions");

    store.shutdown().await;
}
