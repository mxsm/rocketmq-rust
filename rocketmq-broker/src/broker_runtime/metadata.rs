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

use super::*;
pub(super) struct BrokerMetadata {
    pub(super) configuration_error: Option<String>,
    #[cfg(feature = "rocksdb_store")]
    pub(super) rocksdb_config_managers: Option<BrokerRocksDbConfigManagers>,
}

impl BrokerMetadata {
    pub(super) fn new(
        configuration_error: Option<String>,
        #[cfg(feature = "rocksdb_store")] rocksdb_config_managers: Option<BrokerRocksDbConfigManagers>,
    ) -> Self {
        Self {
            configuration_error,
            #[cfg(feature = "rocksdb_store")]
            rocksdb_config_managers,
        }
    }
}

impl BrokerRuntime {
    /// Loads the Broker's metadata during startup.
    ///
    /// Checks metadata I/O and loads the topic configuration first. Then loads
    /// the topic queue mappings, consumer offsets, subscription groups, consumer
    /// filters, and consumer order information. All five loaders in this group
    /// run before their results are checked. Returns `Ok(())` when all loads succeed.
    ///
    /// # Errors
    ///
    /// Returns a [`BrokerStartupError`] for a metadata I/O initialization error
    /// or a failed load. It preserves error sources from metadata I/O and the
    /// topic configuration coordinator.
    /// A loader that reports `false` produces an error naming that component.
    pub(super) async fn initialize_metadata(&self) -> Result<(), BrokerStartupError> {
        info!("======Starting initialize metadata========");
        let started = std::time::Instant::now();
        if let Some(Err(error)) = self.composition.state.metadata_io.as_ref() {
            return Err(BrokerStartupError::initialization_source(
                "metadata_io_actor",
                error.clone(),
            ));
        }
        match self.composition.state.topic_config_coordinator().load().await {
            Ok(true) => {}
            Ok(false) => {
                return Err(BrokerStartupError::metadata_load("topic_config"));
            }
            Err(error) => {
                return Err(BrokerStartupError::initialization_source("topic_config", error));
            }
        }
        let topic_config_ms = started.elapsed().as_millis();
        let loaded_components = [
            (
                "topic_queue_mapping",
                self.composition.state.topic_queue_mapping_manager().load(),
            ),
            (
                "consumer_offset",
                self.composition.state.consumer_offset_manager().load(),
            ),
            (
                "subscription_group",
                self.composition.state.subscription_group_manager().load(),
            ),
            (
                "consumer_filter",
                self.composition.state.consumer_filter_manager().load(),
            ),
            (
                "consumer_order_info",
                self.composition.state.consumer_order_info_manager().load(),
            ),
        ];
        info!(
            "broker metadata load cost: {} ms, topicConfig: {} ms",
            started.elapsed().as_millis(),
            topic_config_ms
        );
        for (component, loaded) in loaded_components {
            if !loaded {
                return Err(BrokerStartupError::metadata_load(component));
            }
        }
        Ok(())
    }

    pub(super) async fn update_namesrv_addr(&mut self) {
        self.composition.state.update_namesrv_addr_inner().await;
    }

    /// Register broker to name remoting_server
    pub(crate) async fn register_broker_all(
        &mut self,
        check_order_config: bool,
        oneway: bool,
        force_register: bool,
    ) -> Result<BrokerRegistrationStatus, BrokerRegistrationError> {
        self.composition
            .state
            .build_registration_runtime()
            .register_broker_all(check_order_config, oneway, force_register)
            .await
    }
}
