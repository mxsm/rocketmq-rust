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

use std::any::Any;
use std::collections::HashMap;
use std::path::Path;

use crate::broker_error::BrokerResult as Result;

use rocketmq_runtime::common::file_utils;

pub(crate) use super::metadata_load::read_metadata_file;
pub use super::metadata_load::MetadataFileProblem;
pub use super::metadata_load::MetadataLoadError;
pub use super::metadata_load::MetadataLoadState;
pub(crate) use super::metadata_load::MetadataSource;

/// A table of Broker metadata that is stored in one JSON file, or in a database.
pub trait ConfigManager {
    /// Returns whether immutable snapshots may be persisted by the shared
    /// metadata I/O actor.
    ///
    /// Backends with their own transactional engine, such as RocksDB, return
    /// `false` and are routed through the injected blocking executor instead.
    fn supports_metadata_io_actor(&self) -> bool {
        true
    }

    /// Returns the state that tells whether the stored metadata was loaded.
    ///
    /// Every writer of the metadata checks it, so that a manager that was not
    /// loaded cannot replace the stored metadata with its defaults.
    fn load_state(&self) -> &MetadataLoadState;

    /// Loads the stored metadata and then allows writing it.
    ///
    /// Without any stored metadata the manager keeps its defaults, and the
    /// load succeeds.
    ///
    /// # Errors
    ///
    /// Returns an error when stored metadata exists but cannot be used. The
    /// manager writes nothing until a later load succeeds.
    fn load(&self) -> std::result::Result<(), MetadataLoadError> {
        self.load_state().finish_load(self.load_tables())
    }

    /// Reads the stored metadata into the tables. The default implementation
    /// reads the file at [`Self::config_file_path`] or its backup.
    ///
    /// Callers use [`Self::load`], which also allows writing the metadata.
    ///
    /// # Errors
    ///
    /// Returns an error when stored metadata exists but cannot be used.
    fn load_tables(&self) -> std::result::Result<(), MetadataLoadError> {
        load_metadata_file(self)?;
        Ok(())
    }

    /// Persists the configuration with a topic.
    ///
    /// This method persists the configuration with a given topic.
    /// The actual implementation is delegated to the `persist` method.
    fn persist_with_topic(&mut self, _topic_name: &str, _t: Box<dyn Any>) -> Result<()> {
        self.persist()
    }

    /// Requests persistence of the manager's current configuration.
    ///
    /// The default implementation ignores the supplied map and delegates to
    /// [`Self::persist`].
    ///
    /// # Errors
    ///
    /// The default implementation propagates any error returned by [`Self::persist`].
    fn persist_map(&mut self, _m: &HashMap<String, Box<dyn Any>>) -> Result<()> {
        self.persist()
    }

    /// Persists the configuration.
    ///
    /// This method persists the configuration to a file whose path is returned by
    /// `config_file_path`. If the encoded configuration is not empty, it writes the
    /// configuration to the file.
    ///
    /// # Errors
    ///
    /// Returns the typed serialization or durability failure, or a lifecycle
    /// error when the metadata was not loaded. Persistence errors are never
    /// converted into a successful return value.
    fn persist(&self) -> Result<()> {
        self.load_state().require_loaded()?;
        let json = self.encode_pretty(true);
        if !json.is_empty() {
            let file_name = self.config_file_path();
            file_utils::string_to_file(json.as_str(), file_name.as_str())
                .map_err(|error| crate::broker_error::io(std::io::Error::other(error)))?;
        }
        Ok(())
    }

    /// Stops the configuration manager.
    ///
    /// This method is a placeholder for stopping the configuration manager.
    /// The actual implementation should be provided by the implementer of the trait.
    ///
    /// # Returns
    /// * `true` by default.
    fn stop(&mut self) -> bool {
        true
    }

    /// Returns the file path for the configuration file.
    ///
    /// This method should be implemented to return the path of the configuration file
    /// that the `ConfigManager` will use to load or persist the configuration.
    ///
    /// # Returns
    /// A `String` representing the path of the configuration file.
    fn config_file_path(&self) -> String;

    /// Encodes the current configuration into a `String`.
    ///
    /// This method leverages `encode_pretty` with `pretty_format` set to `false` to encode
    /// the current configuration into a compact `String` representation.
    ///
    /// # Returns
    /// A `String` representing the encoded configuration in a compact format.
    fn encode(&self) -> String {
        self.encode_pretty(false)
    }

    /// Encodes the current configuration into a `String` with an option for pretty formatting.
    ///
    /// This method encodes the current configuration into a `String`. It offers an option to
    /// format the output in a more readable (pretty) format if `pretty_format` is `true`.
    ///
    /// # Arguments
    /// * `pretty_format` - A boolean indicating whether the output should be pretty formatted.
    ///
    /// # Returns
    /// A `String` representing the encoded configuration, optionally in a pretty format.
    fn encode_pretty(&self, pretty_format: bool) -> String;

    /// Replaces the tables with the metadata of a JSON text.
    ///
    /// The text may come from a Java Broker, which leaves integer map keys
    /// unquoted. Entries that are valid JSON but fail a check are skipped.
    ///
    /// # Errors
    ///
    /// Returns the error of the JSON decoder, with its line and column. The
    /// tables and the data version are unchanged then.
    fn decode(&self, json_string: &str) -> serde_json::Result<()>;
}

/// Reads the metadata file of a manager, or its backup, into the tables.
///
/// # Errors
///
/// Returns an error when stored metadata exists but cannot be used.
pub(crate) fn load_metadata_file<M>(manager: &M) -> std::result::Result<MetadataSource, MetadataLoadError>
where
    M: ConfigManager + ?Sized,
{
    let path = manager.config_file_path();
    read_metadata_file(Path::new(&path), |json| manager.decode(json)).map(|(source, _)| source)
}

/// Loads the tables from a database, or moves the metadata file of an earlier
/// configuration into the database while that is empty.
///
/// # Errors
///
/// Returns an error when the database fails or the file cannot be used. An
/// empty database is still empty after an unusable file.
#[cfg(feature = "rocksdb_store")]
pub(crate) fn load_database_or_migrate_file<M>(
    manager: &M,
    database: &super::rocksdb_manager::RocksDbBrokerConfigManager,
    load_database: impl FnOnce() -> Result<()>,
    write_database: impl FnOnce() -> Result<()>,
) -> std::result::Result<(), MetadataLoadError>
where
    M: ConfigManager + ?Sized,
{
    if !database.default_cf_is_empty().map_err(MetadataLoadError::Database)? {
        return load_database().map_err(MetadataLoadError::Database);
    }
    match load_metadata_file(manager)? {
        MetadataSource::Empty => Ok(()),
        MetadataSource::Primary | MetadataSource::Backup => write_database().map_err(MetadataLoadError::Database),
    }
}
