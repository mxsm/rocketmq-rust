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

//! Forward the original result even when a recording cannot be encoded.
//! The caller rejects that entire round, never an individual live read.

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::{
    AdminFuture, AdminResult, broker, broker_lag, client_connection, config_state, consumer, consumer_observation,
    consumer_runtime, infrastructure_observation, lite, message, message_index, proxy, queue, security, topic,
    topic_observation,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, to_value};
use tokio::time::Instant;

use super::methods::read_methods;
use crate::next::columns::Kind;
use crate::next::reads::{Error, Reads};

type Masters = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "verb", content = "kind", rename_all = "lowercase")]
pub(in crate::next) enum Verb {
    Get,
    Ls(Kind),
    Refs,
    Why,
}

/// A successful optional query can be JSON null. Retain the discriminator.
#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum RecordedQueryResult {
    Ok(Value),
    Err(&'static str),
}

#[derive(Serialize)]
pub(in crate::next) struct Call {
    t: i64,
    q: &'static str,
    req: Value,
    #[serde(flatten)]
    result: RecordedQueryResult,
    // A closed admin session and a promoted client error share one code.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    promoted: bool,
    ms: u64,
    #[serde(flatten)]
    verb: Verb,
    target: usize,
    /// Only the batched lag query charges a caller's mutable budget itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    cost: Option<usize>,
}

impl Call {
    /// The Broker registrations that a health diagnosis observed, if any.
    pub(in crate::next) fn inventory(&self) -> Option<Vec<broker::HealthBroker>> {
        match &self.result {
            RecordedQueryResult::Ok(rows) if self.q == "query_health_inventory" => Vec::deserialize(rows).ok(),
            _ => None,
        }
    }
}

pub(in crate::next) struct Recording<'r, R: Reads + ?Sized> {
    inner: &'r mut R,
    verb: Verb,
    target: usize,
    calls: Result<Vec<Call>, Error>,
}

struct Started {
    t: i64,
    at: Instant,
}

impl Started {
    fn now() -> Self {
        Self {
            t: Utc::now().timestamp_millis(),
            at: Instant::now(),
        }
    }
}

impl<'r, R: Reads + ?Sized> Recording<'r, R> {
    pub(in crate::next) fn new(inner: &'r mut R) -> Self {
        Self {
            inner,
            verb: Verb::Get,
            target: 0,
            calls: Ok(Vec::new()),
        }
    }

    // A queue growth query reads the same request twice. Keep its two
    // observations separate from subsequent diagnosis reads in this round.
    pub(in crate::next) fn select(&mut self, target: usize, verb: Verb) {
        self.verb = verb;
        self.target = target;
    }

    pub(in crate::next) fn finish(self) -> Result<Vec<Call>, Error> {
        self.calls
    }

    fn save<T>(
        &mut self,
        started: Started,
        method: &'static str,
        request: serde_json::Result<Value>,
        result: &AdminResult<T>,
        encode: impl FnOnce(&T) -> serde_json::Result<Value>,
        cost: Option<usize>,
    ) {
        let ms = u64::try_from(started.at.elapsed().as_millis()).unwrap_or(u64::MAX);
        let Ok(calls) = &mut self.calls else { return };
        let promoted = result.as_ref().is_err_and(|err| {
            err.code() == rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED.code() && !err.is_session_closed()
        });
        let response = match result {
            Ok(value) => encode(value).map(RecordedQueryResult::Ok),
            // Never serialize the error, private detail or upstream message.
            Err(error) => Ok(RecordedQueryResult::Err(error.code().as_str())),
        };
        match (request, response) {
            (Ok(req), Ok(result)) => calls.push(Call {
                t: started.t,
                q: method,
                req,
                result,
                promoted,
                ms,
                target: self.target,
                verb: self.verb,
                cost,
            }),
            _ => self.calls = Err(Error::Unavailable("Could not encode a recorded read.")),
        }
    }
}

pub(super) fn arguments<const N: usize>(fields: [(&str, serde_json::Result<Value>); N]) -> serde_json::Result<Value> {
    fields
        .into_iter()
        .map(|(name, value)| Ok((name.to_owned(), value?)))
        .collect::<serde_json::Result<_>>()
        .map(Value::Object)
}

// The inventory belongs to Core and intentionally has no wire contract.
#[derive(Serialize, Deserialize)]
#[serde(remote = "consumer::ClusterConsumerInventory")]
pub(super) struct Inventory {
    groups: BTreeSet<String>,
    topics: BTreeSet<String>,
}

macro_rules! encode {
    (cluster_consumer_inventory, $value:ident) => {
        Inventory::serialize($value, serde_json::value::Serializer)
    };
    ($method:ident, $value:ident) => {
        to_value($value)
    };
}

// These two traits intentionally share one Rust method name.
macro_rules! method_name {
    ($module:ident, query_config_cas_state) => {
        concat!(stringify!($module), ".query_config_cas_state")
    };
    ($module:ident, $method:ident) => {
        stringify!($method)
    };
}

pub(super) use method_name;

macro_rules! forward {
    ($($module:ident::$capability:ident {
        $($method:ident($($arg:ident: $ty:ty),*) -> $out:ty;)+
    })+) => {
        $(impl<R: Reads + ?Sized> $module::$capability for Recording<'_, R> {
            $(fn $method<'a>(&'a mut self, $($arg: $ty),*) -> AdminFuture<'a, $out> {
                Box::pin(async move {
                    let key = arguments([$( (stringify!($arg), to_value($arg)) ),*]);
                    let started = Started::now();
                    let result = $module::$capability::$method(self.inner, $($arg),*).await;
                    self.save(started, method_name!($module, $method), key, &result,
                        |value| encode!($method, value), None);
                    result
                })
            })+
        })+
    };
}

read_methods!(forward);

pub(super) fn lag_arguments(request: &broker_lag::QueryBrokerLagRequest) -> serde_json::Result<Value> {
    arguments([
        ("brokers", to_value(request.brokers())),
        ("groups", to_value(request.groups())),
        ("timeout", to_value(request.timeout())),
    ])
}

impl<R: Reads + ?Sized> broker_lag::BrokerLagQueryAdmin for Recording<'_, R> {
    fn query_broker_lag<'a>(
        &'a mut self,
        request: &'a broker_lag::QueryBrokerLagRequest,
        remaining_calls: &'a mut usize,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<broker_lag::GroupLagRow>>> {
        Box::pin(async move {
            let before = *remaining_calls;
            let args = lag_arguments(request);
            let started = Started::now();
            let result = self.inner.query_broker_lag(request, remaining_calls).await;
            self.save(
                started,
                "query_broker_lag",
                args,
                &result,
                |value| to_value(value),
                Some(before.saturating_sub(*remaining_calls)),
            );
            result
        })
    }
}
