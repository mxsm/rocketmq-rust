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

pub mod local_file_message_store;
pub mod recovery;
mod release_checkpoint;
pub(crate) mod runtime_state;

#[cfg(feature = "rocksdb_store")]
pub mod rocksdb_message_store;

pub use release_checkpoint::StoreReleaseCheckpointService;

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::append::AppendBatch;
use crate::append::AppendMessage;
use bytes::Bytes;
use bytes::BytesMut;
use cheetah_string::CheetahString;
use rocketmq_model::common::boundary_type::BoundaryType;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use rocketmq_store_api::StoreHealthScope;
use rocketmq_store_api::StoreHealthSnapshot;
use rocketmq_store_api::TimerRecallRegistration;
use rocketmq_store_api::TimerRecallRequest;
use rocketmq_store_api::TimerRecallStatus;
use rocketmq_store_api::WriteLeaseToken;

use crate::base::allocate_mapped_file_service::AllocateMappedFileService;
use crate::base::commit_log_dispatcher::CommitLogDispatcher;
use crate::base::dispatch_request::DispatchRequest;
use crate::base::flush_manager::SyncFlushRuntimeInfo;
use crate::base::get_message_result::GetMessageResult;
use crate::base::message_arriving_listener::MessageArrivingListener;
use crate::base::message_result::AppendMessageResult;
use crate::base::message_result::PutMessageResult;
use crate::base::message_store_engine::MessageStoreEngine;
use crate::base::message_store_engine::MessageStoreShutdownReport;
use crate::base::message_store_engine::PutMessagePreflight;
use crate::base::message_store_engine::StateMachineVersionView;
use crate::base::message_store_reader::MessageStoreReader;
use crate::base::query_message_request::QueryMessageRequest;
use crate::base::query_message_result::QueryMessageResult;
use crate::base::select_result::SelectMappedBufferResult;
use crate::base::store_checkpoint::StoreCheckpoint;
use crate::base::store_stats_service::StoreStatsService;
use crate::base::transient_store_pool::TransientStorePool;
use crate::capability::ConsumeQueueStatistics;
use crate::config::message_store_config::MessageStoreConfig;
use crate::consume_queue::mapped_file_queue::FlushProgress;
use crate::filter::ArcMessageFilter;
use crate::filter::MessageFilter;
use crate::ha::general_ha_service::GeneralHAService;
use crate::hook::put_message_hook::ArcPutMessageHook;
use crate::log_file::commit_log::CommitLog;
use crate::log_file::mapped_file::MappedFile;
use crate::message_store::local_file_message_store::LocalFileMessageStore;
#[cfg(feature = "rocksdb_store")]
use crate::message_store::rocksdb_message_store::RocksDBMessageStore;
use crate::queue::local_file_consume_queue_store::ConsumeQueueStore;
use crate::queue::ArcConsumeQueue;
use crate::stats::broker_stats_manager::BrokerStatsManager;
use crate::store::running_flags::RunningFlags;
use crate::store_error::StoreError;
use crate::store_ports::MessageStore;
use crate::timer::timer_message_store::TimerMessageStore;

macro_rules! store_composition_methods {
    () => {
        pub fn set_message_arriving_listener(
            &mut self,
            message_arriving_listener: Option<Arc<Box<dyn MessageArrivingListener + Sync + Send + 'static>>>,
        ) {
            match self {
                Self::LocalFileStore(store) => store.set_message_arriving_listener(message_arriving_listener),
                #[cfg(feature = "rocksdb_store")]
                Self::RocksDBStore(store) => store
                    .local_file_store_mut()
                    .set_message_arriving_listener(message_arriving_listener),
            }
        }

        pub async fn reput_once(&mut self) {
            match self {
                Self::LocalFileStore(store) => store.reput_once().await,
                #[cfg(feature = "rocksdb_store")]
                Self::RocksDBStore(store) => store.local_file_store_mut().reput_once().await,
            }
        }

        pub fn consume_queue_store_mut(&mut self) -> &mut ConsumeQueueStore {
            match self {
                Self::LocalFileStore(store) => store.consume_queue_store_mut(),
                #[cfg(feature = "rocksdb_store")]
                Self::RocksDBStore(store) => store.local_file_store_mut().consume_queue_store_mut(),
            }
        }

        #[cfg(feature = "rocksdb_store")]
        pub fn rocksdb_ticker_metrics(&self) -> Option<rocketmq_observability::metrics::rocksdb::RocksDbTickerMetrics> {
            match self {
                Self::LocalFileStore(_) => None,
                Self::RocksDBStore(store) => Some(store.rocksdb_store().ticker_metrics()),
            }
        }

        #[cfg(feature = "tieredstore")]
        pub fn tiered_store_metrics(
            &self,
        ) -> Option<Arc<rocketmq_observability::metrics::tiered_store::TieredStoreMetrics>> {
            match self {
                Self::LocalFileStore(store) => store.tiered_store_metrics(),
                #[cfg(feature = "rocksdb_store")]
                Self::RocksDBStore(store) => store.local_file_store().tiered_store_metrics(),
            }
        }
    };
}

impl MessageStore {
    store_composition_methods!();
}

#[whichever::dispatch]
impl MessageStoreReader for MessageStore {}

#[whichever::dispatch]
impl MessageStoreEngine for MessageStore {
    async fn shutdown(&mut self) {
        if let Err(error) = self.shutdown_gracefully().await {
            tracing::warn!(error = %error, "message store shutdown failed");
        }
    }
}
