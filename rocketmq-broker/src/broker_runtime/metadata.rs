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

/// Loads the metadata of one manager and names it in the error.
pub(super) fn load_metadata(manager: &(impl ConfigManager + ?Sized)) -> Result<(), BrokerStartupError> {
    manager
        .load()
        .map_err(|error| BrokerStartupError::metadata_load(manager.load_state().component(), error))
}

impl BrokerRuntime {
    /// Loads the Broker's metadata during startup.
    ///
    /// Checks metadata I/O and loads the topic configuration first. Then loads
    /// the topic queue mappings, consumer offsets, subscription groups, consumer
    /// filters, consumer order information, and message request modes, and stops
    /// at the first failure.
    ///
    /// # Errors
    ///
    /// Returns a [`BrokerStartupError`] that names the component and keeps the
    /// source of a metadata I/O initialization error or a failed load.
    pub(super) async fn initialize_metadata(&self) -> Result<(), BrokerStartupError> {
        info!("======Starting initialize metadata========");
        let started = std::time::Instant::now();
        if let Some(Err(error)) = self.composition.state.metadata_io.as_ref() {
            return Err(BrokerStartupError::initialization_source(
                "metadata_io_actor",
                error.clone(),
            ));
        }
        self.composition.state.topic_config_coordinator().load().await?;
        let topic_config_ms = started.elapsed().as_millis();
        load_metadata(self.composition.state.topic_queue_mapping_manager())?;
        load_metadata(self.composition.state.consumer_offset_manager())?;
        load_metadata(self.composition.state.subscription_group_manager())?;
        load_metadata(self.composition.state.consumer_filter_manager())?;
        load_metadata(self.composition.state.consumer_order_info_manager())?;
        load_metadata(&self.composition.state.message_request_mode_manager)?;
        info!(
            "broker metadata load cost: {} ms, topicConfig: {} ms",
            started.elapsed().as_millis(),
            topic_config_ms
        );
        Ok(())
    }

    /// Logs the metadata that was never loaded. The shutdown must not save it, because the tables
    /// still hold their defaults.
    pub(super) fn log_metadata_left_unsaved(&self) {
        let state = &self.composition.state;
        let load_states = [
            state.topic_config_manager.as_deref().map(ConfigManager::load_state),
            Some(state.topic_queue_mapping_manager().load_state()),
            Some(state.consumer_offset_manager().load_state()),
            state.subscription_group_manager.as_ref().map(ConfigManager::load_state),
            state.consumer_filter_manager.as_ref().map(ConfigManager::load_state),
            state
                .consumer_order_info_manager
                .as_deref()
                .map(ConfigManager::load_state),
            state.schedule_message_service.as_deref().map(ConfigManager::load_state),
        ];
        let components = load_states
            .into_iter()
            .flatten()
            .filter(|load_state| !load_state.is_loaded())
            .map(MetadataLoadState::component)
            .collect::<Vec<_>>();
        if !components.is_empty() {
            warn!(
                ?components,
                "Metadata that was not loaded is not saved, its files are unchanged"
            );
        }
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
