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

use crate::ha::ha_connection_state::HAConnectionState;

#[trait_variant::make(Send)]
pub trait HAClient: Sync {
    /// Start the HA client
    ///
    /// This initializes the client and begins connection attempts to the master.
    async fn start(&self);

    /// Shutdown the HA client
    ///
    /// This terminates all connections and stops background tasks.
    async fn shutdown(&self);

    /// Marks the client as `Ready` unless its owner has been cancelled or the
    /// client is already in `Shutdown`.
    ///
    /// The service loop attempts the connection. Calling `wakeup` does not
    /// interrupt a pending reconnect delay.
    async fn wakeup(&self);

    /// Records the master address. An empty string clears the stored address.
    ///
    /// In `DefaultHAClient`, use [`Self::update_ha_master_address`] to change
    /// the endpoint used for replication connections.
    async fn update_master_address(&self, new_address: &str);

    /// Update the HA master address
    ///
    /// # Parameters
    /// * `new_address` - The new HA address to connect to
    async fn update_ha_master_address(&self, new_address: &str);

    /// Returns the stored master address when it is immediately available.
    /// `DefaultHAClient` returns an empty string if the address is unset or its
    /// lock is busy. `AutoSwitchHAClient` tries its delegate when the local
    /// address is unavailable.
    fn get_master_address(&self) -> String;

    /// Get the current HA master address
    ///
    /// # Returns
    /// The HA master address as a string
    fn get_ha_master_address(&self) -> String;

    /// Get the read activity timestamp in milliseconds since the Unix epoch.
    ///
    /// In `DefaultHAClient`, the timestamp is initialized at construction and
    /// refreshed when an endpoint becomes active and after successful reads
    /// from the current endpoint. It can therefore be nonzero before the first
    /// read completes. Closing the master connection resets it to zero. The
    /// housekeeping loop uses it to expire connections that see no read
    /// activity within `ha_housekeeping_interval`.
    ///
    /// # Returns
    /// Timestamp in milliseconds since epoch
    fn get_last_read_timestamp(&self) -> i64;

    /// Get the timestamp of the last write operation
    ///
    /// # Returns
    /// Timestamp in milliseconds since epoch
    fn get_last_write_timestamp(&self) -> i64;

    /// Returns the connection state if the read lock is immediately available.
    /// Otherwise returns `HAConnectionState::Ready` as a fallback.
    fn get_current_state(&self) -> HAConnectionState;

    /// Attempts to change the connection state for testing.
    /// If the write lock is unavailable, this call leaves the state unchanged.
    ///
    /// # Parameters
    /// * `ha_connection_state` - The new state to set
    fn change_current_state(&self, ha_connection_state: HAConnectionState);

    /// Disconnect from the master (for testing)
    async fn close_master(&self);

    /// Get the data transfer rate per second
    ///
    /// # Returns
    /// Number of bytes transferred per second
    fn get_transferred_byte_in_second(&self) -> i64;
}
