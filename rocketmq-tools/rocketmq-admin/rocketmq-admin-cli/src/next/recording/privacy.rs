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

//! Project every call through its read contract before it reaches disk.
//! Field names in logical inventories are data. A recursive blocklist would
//! confuse e.g. a Topic named "password" with a credential on a result row.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rocketmq_admin_core::core::query::{AdminQueryResult, SOURCE_FAILURE_OVERFLOW_WARNING, SOURCE_FAILURE_WARNING};
use rocketmq_admin_core::core::{
    broker, broker_lag, client_connection, config_state, consumer, consumer_observation, consumer_runtime,
    infrastructure_observation, lite, message, message_index, proxy, queue, security, topic, topic_observation,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::methods::read_methods;
use super::session::method_name;
use crate::next::reads::Error;

type Masters = BTreeMap<String, String>;

#[derive(Deserialize, Serialize)]
struct Inventory(#[serde(with = "super::session::Inventory")] consumer::ClusterConsumerInventory);

#[derive(Deserialize, Serialize)]
struct LagArguments {
    brokers: Masters,
    groups: BTreeSet<String>,
    timeout: Duration,
}

fn rejected() -> Error {
    Error::Unavailable("Cannot safely store an admin read.")
}

// Drop unknown fields using the same typed contract that produced the
// result. Never include Serde diagnostics or remote text in an error.
fn project<T: DeserializeOwned + Serialize>(input: Value, omit: fn(&mut T)) -> Result<Value, Error> {
    let mut data: T = serde_json::from_value(input).map_err(|_| rejected())?;
    omit(&mut data);
    serde_json::to_value(data).map_err(|_| rejected())
}

fn metadata(message: &mut message::MessageMetadata) {
    // Keep the physical identifier used by get. UNIQ_KEY is a user property.
    message.unique_message_id = None;
}

fn runtime(data: &mut consumer_runtime::ConsumerClientRuntime) {
    for subscription in &mut data.subscriptions {
        subscription.expression = None;
    }
}

fn diagnostics(report: &mut broker::QueryBrokerDiagnosticsResult) {
    for item in &mut report.brokers {
        item.warnings.retain(|warning| {
            matches!(
                warning.as_str(),
                "broker_diagnostics_contract_unsupported" | "broker_diagnostics_fields_missing"
            )
        });
    }
}

// A few contracts also carry opaque text or attribute collections. Narrow
// those fields without changing the type or the live response.
macro_rules! omit {
    (query_message_metadata) => {
        metadata
    };
    (query_message_metadata_pinned) => {
        metadata
    };
    (query_queue_message_metadata) => {
        |row| {
            if let Some(message) = row {
                metadata(message);
            }
        }
    };
    (query_message_trace) => {
        |data| {
            for record in &mut data.records {
                record.keys.clear();
                record.tags = None;
            }
        }
    };
    (query_consumer_client_runtime) => {
        runtime
    };
    (query_consumer_client_runtime_pinned) => {
        runtime
    };
    (query_dashboard_consumer_connection) => {
        |data| {
            for subscription in &mut data.subscriptions {
                subscription.sub_string.clear();
                subscription.tags_set.clear();
                subscription.code_set.clear();
            }
        }
    };
    (query_dashboard_consumer_config) => {
        |data| {
            data.attributes.clear();
            data.group_retry_policy_json.clear();
        }
    };
    (get_topic_config) => {
        |data| data.attributes.clear()
    };
    (get_topic_current_stats) => {
        |data| {
            for failure in &mut data.failures {
                failure.error.clear();
            }
        }
    };
    (query_broker_diagnostics) => {
        diagnostics
    };
    (query_broker_diagnostics_target_with_evidence) => {
        |data| diagnostics(&mut data.data)
    };
    ($method:ident) => {
        |_| {}
    };
}

macro_rules! argument {
    (str) => {
        String
    };
    ($ty:path) => {
        $ty
    };
}

macro_rules! result {
    (cluster_consumer_inventory, $out:ty) => {
        Inventory
    };
    ($method:ident, $out:ty) => {
        $out
    };
}

// Use the forwarder's signatures as the field allowlist. All parameters
// except the separately handled mutable lag budget are borrowed or scalar.
macro_rules! project_methods {
    ($($module:ident::$capability:ident {
        $($method:ident($($arg:ident: $(&'a)? $($ty:ident)::+),*) -> $out:ty;)+
    })+) => {
        fn project_read(name: &str, request: &mut Value, answer: Option<&mut Value>) -> Result<(), Error> {
            let args = request.as_object_mut().ok_or_else(rejected)?;
            match name {
                $($(method_name!($module, $method) => {
                    let fields = [$(
                        (stringify!($arg).to_owned(), project::<argument!($($ty)::+)>(
                            args.remove(stringify!($arg)).ok_or_else(rejected)?, |_| {}
                        )?),
                    )*];
                    *request = Value::Object(fields.into_iter().collect());
                    if let Some(value) = answer {
                        *value = project::<result!($method, $out)>(value.take(), omit!($method))?;
                    }
                })+)+
                "query_broker_lag" => {
                    *request = project::<LagArguments>(request.take(), |_| {})?;
                    if let Some(value) = answer {
                        *value = project::<AdminQueryResult<Vec<broker_lag::GroupLagRow>>>(value.take(), |_| {})?;
                    }
                }
                _ => return Err(rejected()),
            }
            Ok(())
        }
    };
}

read_methods!(project_methods);

// Only host:port endpoints belong in an address map. A NameServer can
// return an arbitrary string in a route, including a URL with user info.
fn check_addresses(method: &str, request: &Value, answer: Option<&Value>) -> Result<(), Error> {
    let endpoint = |value: &Value| value.as_str().is_some_and(broker::is_valid_remoting_endpoint);
    let addresses = |map: &Value| map.as_object().is_some_and(|map| map.values().all(endpoint));
    if let Some(pins) = request.get("masters").or_else(|| request.get("brokers"))
        && !addresses(pins)
    {
        return Err(rejected());
    }
    if let Some(arg) = request.get("request").or_else(|| request.get("instance")) {
        for name in ["broker_addr", "proxy_addr", "address"] {
            if let Some(addr) = arg.get(name)
                && !addr.is_null()
                && !endpoint(addr)
            {
                return Err(rejected());
            }
        }
    }
    if let Some(broker) = request.get("broker")
        && method == "query_health_ha"
        && !addresses(&broker["broker_addrs"])
    {
        return Err(rejected());
    }
    let inventory = match method {
        "get_topic_route" => answer.and_then(|route| route.get("brokers")),
        "query_health_inventory" => answer,
        _ => None,
    };
    if inventory
        .and_then(Value::as_array)
        .is_some_and(|rows| rows.iter().any(|row| !addresses(&row["broker_addrs"])))
    {
        return Err(rejected());
    }
    Ok(())
}

fn warning(item: &Value) -> bool {
    matches!(
        item.as_str(),
        Some(
            SOURCE_FAILURE_WARNING
                | SOURCE_FAILURE_OVERFLOW_WARNING
                | broker_lag::BROKER_LAG_BUDGET_WARNING
                | consumer_observation::CONSUMER_DETAILS_TOTAL_SATURATED_WARNING
                | consumer_observation::CONSUMER_PROGRESS_TRUNCATED_WARNING
                | consumer_observation::CONSUMER_PROGRESS_TOTAL_SATURATED_WARNING
                | consumer_observation::CONSUMER_PROGRESS_INVALID_TPS_WARNING
                | topic_observation::TOPIC_STATS_TRUNCATED_WARNING
                | topic_observation::TOPIC_STATS_TOTAL_SATURATED_WARNING
                | topic_observation::TOPIC_SUBSCRIBERS_TRUNCATED_WARNING
                | "broker_diagnostics_incomplete"
        )
    )
}

pub(super) fn scrub(call: &mut Value) -> Result<(), Error> {
    // On failure leave no persistable copy in the caller's buffer.
    let Value::Object(mut fields) = call.take() else {
        return Err(rejected());
    };
    let Some(Value::String(method)) = fields.remove("q") else {
        return Err(rejected());
    };
    // These lookups would disclose a message property in the request key
    // or a list of ACL identities. No recording collector needs either.
    if matches!(method.as_str(), "find_messages_by_key" | "query_acl_users") {
        return Err(rejected());
    }
    let mut request = fields.remove("req").ok_or_else(rejected)?;
    let mut answer = fields.remove("ok");
    match (fields.get("err"), &answer) {
        (None, Some(_)) => {}
        (Some(Value::String(code)), None) if rocketmq_error::descriptor_by_code(code).is_some() => {}
        _ => return Err(rejected()),
    }
    project_read(&method, &mut request, answer.as_mut())?;
    check_addresses(&method, &request, answer.as_ref())?;
    let lifecycle =
        fields.get("err").and_then(Value::as_str) == Some(rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED.code().as_str());
    fields.retain(|key, value| match key.as_str() {
        "promoted" => lifecycle && value.as_bool() == Some(true),
        "t" => value.is_i64(),
        "target" | "ms" | "cost" => value.is_u64(),
        "verb" => matches!(value.as_str(), Some("get" | "ls" | "refs" | "why")),
        "kind" => matches!(
            value.as_str(),
            Some("groups" | "topics" | "clients" | "queues" | "brokers")
        ),
        "err" => true,
        _ => false,
    });
    if !["t", "target", "verb", "ms"]
        .iter()
        .all(|key| fields.contains_key(*key))
        || (fields.get("verb").and_then(Value::as_str) == Some("ls")) != fields.contains_key("kind")
        || (method == "query_broker_lag") != fields.contains_key("cost")
    {
        return Err(rejected());
    }
    if let Some(mut value) = answer {
        if let Some(warnings) = value.get_mut("warnings").and_then(Value::as_array_mut) {
            warnings.retain(warning);
        }
        fields.insert("ok".into(), value);
    }
    fields.insert("req".into(), request);
    fields.insert("q".into(), Value::String(method));
    *call = Value::Object(fields);
    Ok(())
}
