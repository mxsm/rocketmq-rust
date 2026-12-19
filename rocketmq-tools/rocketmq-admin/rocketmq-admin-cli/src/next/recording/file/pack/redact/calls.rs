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

//! Classify identifiers after v1 typed projection. Map keys in inventories
//! and routes are data, even when a name happens to match a schema key.

use serde_json::Value;

use super::{Error, Pass, Role, UNSAFE};

impl Pass<'_> {
    pub(in crate::next::recording::file::pack) fn call(&mut self, call: &mut Value) -> Result<(), Error> {
        // Each added recording method needs an explicit review of its key
        // domains, including optional data and partial evidence.
        let table = match call["q"].as_str().ok_or(UNSAFE)? {
            "get_all_subscription_group" => Some(Some(Role::Group)),
            "get_all_topic_config" => Some(Some(Role::Topic)),
            "query_slow_consumer_protection_pinned"
            | "query_group_connections_pinned"
            | "query_group_enablement_pinned"
            | "query_ha_pinned"
            | "query_consumer_lag_pinned" => Some(None),
            "get_topic_route"
            | "get_topic_inventory"
            | "cluster_consumer_inventory"
            | "query_broker_lag"
            | "query_health_inventory"
            | "query_health_runtime"
            | "query_health_config"
            | "query_health_ha"
            | "query_broker_runtime_pinned"
            | "query_consumer_connections_pinned"
            | "query_consumer_client_runtime_pinned"
            | "query_pinned_consumer_progress"
            | "query_topic_stats_pinned"
            | "query_topic_subscribers_pinned"
            | "query_message_metadata_pinned"
            | "query_queue_message_metadata" => None,
            _ => return Err(UNSAFE),
        };
        self.fields(call.get_mut("req").ok_or(UNSAFE)?)?;
        if let Some(ok) = call.get_mut("ok") {
            if let Some(inner) = table {
                self.keys(ok.get_mut("data").ok_or(UNSAFE)?, Role::Broker, |pass, entries| {
                    if let Some(role) = inner {
                        pass.keys(entries, role, Self::fields)
                    } else {
                        pass.fields(entries)
                    }
                })?;
                if let Some(failures) = ok.get_mut("source_failures") {
                    self.fields(failures)?;
                }
            } else {
                self.fields(ok)?;
            }
        }
        Ok(())
    }

    fn keys(
        &mut self,
        value: &mut Value,
        role: Role,
        mut visit: impl FnMut(&mut Self, &mut Value) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let map = value.as_object_mut().ok_or(UNSAFE)?;
        for (key, mut item) in std::mem::take(map) {
            visit(self, &mut item)?;
            if map.insert(self.name(role, &key)?, item).is_some() {
                return Err(UNSAFE);
            }
        }
        Ok(())
    }

    fn strings(&mut self, value: &mut Value, role: Role) -> Result<(), Error> {
        match value {
            Value::String(text) => *text = self.name(role, text)?,
            Value::Array(items) => {
                for item in items {
                    self.strings(item, role)?;
                }
            }
            // Subscriptions may be Topic names or runtime records.
            Value::Object(_) => self.fields(value)?,
            Value::Null => {}
            _ => return Err(UNSAFE),
        }
        Ok(())
    }

    fn fields(&mut self, value: &mut Value) -> Result<(), Error> {
        match value {
            Value::Array(items) => {
                for item in items {
                    self.fields(item)?;
                }
            }
            Value::Object(fields) => {
                for (key, data) in fields {
                    match key.as_str() {
                        "masters" | "brokers" if data.is_object() => {
                            self.keys(data, Role::Broker, |pass, addr| pass.strings(addr, Role::Endpoint))?;
                        }
                        "broker_addrs" => {
                            for addr in data.as_object_mut().ok_or(UNSAFE)?.values_mut() {
                                self.strings(addr, Role::Endpoint)?;
                            }
                        }
                        "brokers_by_client" => {
                            self.keys(data, Role::Client, |pass, brokers| pass.strings(brokers, Role::Broker))?;
                        }
                        "broker_name" | "logical_target" => self.strings(data, Role::Broker)?,
                        "cluster" => self.strings(data, Role::Cluster)?,
                        "consumer_group" | "group_name" | "consumer_groups" | "groups" => {
                            self.strings(data, Role::Group)?
                        }
                        "topic" | "topics" | "subscriptions" => self.strings(data, Role::Topic)?,
                        "message_id" => self.strings(data, Role::Message)?,
                        "zone_name" => self.strings(data, Role::Zone)?,
                        "client_id" | "client_ip" => self.strings(data, Role::Client)?,
                        "broker_addr" => self.strings(data, Role::Endpoint)?,
                        _ => self.fields(data)?,
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}
