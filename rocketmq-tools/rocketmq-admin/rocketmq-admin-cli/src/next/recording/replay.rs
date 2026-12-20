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

//! Read one instant exclusively from v1 observations. This type owns no
//! client, target resolver or connection, even when a read is absent.

mod error;
#[cfg(test)]
mod parity;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::{
    AdminError, AdminFuture, AdminResult, broker, broker_lag, client_connection, config_state, consumer,
    consumer_observation, consumer_runtime, infrastructure_observation, lite, message, message_index, proxy, queue,
    security, topic, topic_observation,
};
use serde::Deserialize;
use serde_json::{Value, to_value};

use super::file::{Header, Sample};
use super::methods::read_methods;
use super::session::{Inventory, Verb, arguments, lag_arguments, method_name};
use crate::next::columns::Kind;
use crate::next::reads::{Error, HealthInventory, Scope, Source};

type Masters = BTreeMap<String, String>;

const INVALID: Error = Error::Unavailable("Invalid recorded read.");

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Reply {
    Ok(Value),
    Err(String),
}

#[derive(Deserialize)]
struct Line {
    t: i64,
    q: String,
    req: Value,
    target: usize,
    #[serde(flatten)]
    verb: Verb,
    cost: Option<usize>,
    #[serde(default)]
    promoted: bool,
    #[serde(flatten)]
    reply: Reply,
}

struct Entry {
    frame: usize,
    position: usize,
    observed: i64,
    start: i64,
    target: usize,
    verb: Verb,
    cost: Option<usize>,
    reply: AdminResult<Value>,
}

impl Entry {
    fn matches(&self, selected: Option<(Option<usize>, Verb)>) -> bool {
        selected.is_some_and(|(target, verb)| verb == self.verb && target.is_none_or(|target| self.target == target))
    }
}

enum Progress {
    Latest,
    First,
    After {
        observed: i64,
        target: usize,
        position: usize,
    },
}

/// The key is the method plus the structured request, never its JSON spelling.
/// Keep only calls inside the time window. The invocation's clock is the
/// recorded round start, distinct from the individual RPC start timestamps.
pub(in crate::next) struct RecordedReads {
    pub(in crate::next) header: Header,
    at: i64,
    observed: Option<i64>,
    index: HashMap<String, HashMap<Value, Vec<Entry>>>,
    selected: Option<(Option<usize>, Verb)>,
    // The v1 clock can repeat. Use input order to distinguish tied samples.
    frames: usize,
    selected_round: Option<(i64, usize)>,
    exact_delivery: bool,
    progress: Progress,
    missing: BTreeSet<&'static str>,
    invalid: bool,
    exhausted: bool,
    mixed_rounds: bool,
}

impl RecordedReads {
    pub(in crate::next) fn new(header: Header, at: i64) -> Self {
        Self {
            header,
            at,
            observed: None,
            index: HashMap::new(),
            selected: None,
            frames: 0,
            selected_round: None,
            exact_delivery: false,
            progress: Progress::Latest,
            missing: BTreeSet::new(),
            invalid: false,
            exhausted: false,
            mixed_rounds: false,
        }
    }

    pub(in crate::next) fn include(&mut self, sample: Sample) -> Result<(), Error> {
        if sample.t > self.at {
            return Ok(());
        }
        self.frames = self.frames.checked_add(1).ok_or(INVALID)?;
        let max_age = self.header.interval_ms.saturating_mul(2);
        for (position, row) in sample.calls.into_iter().enumerate() {
            let t = row["t"].as_i64().ok_or(INVALID)?;
            if t > self.at || t.abs_diff(self.at) > max_age {
                continue;
            }
            let line: Line = serde_json::from_value(row).map_err(|_| INVALID)?;
            if line.target >= self.header.targets.len() || (line.q == "query_broker_lag") != line.cost.is_some() {
                return Err(INVALID);
            }
            let reply = match line.reply {
                Reply::Ok(value) if !line.promoted => Ok(value),
                Reply::Err(code) => Err(error::restore(&code, line.promoted).ok_or(INVALID)?),
                Reply::Ok(_) => return Err(INVALID),
            };
            self.observed = Some(self.observed.map_or(sample.t, |time| time.max(sample.t)));
            let entry = Entry {
                frame: self.frames,
                position,
                observed: sample.t,
                start: line.t,
                target: line.target,
                verb: line.verb,
                cost: line.cost,
                reply,
            };
            if entry.matches(self.selected) {
                self.selected_round = self.selected_round.max(Some((sample.t, self.frames)));
            }
            self.index
                .entry(line.q)
                .or_default()
                .entry(line.req)
                .or_default()
                .push(entry);
        }
        Ok(())
    }

    pub(in crate::next) fn select(&mut self, target: Option<usize>, verb: Verb) {
        self.selected = Some((target, verb));
        self.exact_delivery = false;
        // A newer round can have begun its get without reaching why yet.
        // Keep diagnosis and time-based filters on their own observation clock.
        self.selected_round = self
            .index
            .values()
            .flat_map(|queries| queries.values().flatten())
            .filter(|entry| entry.matches(self.selected))
            .map(|entry| (entry.observed, entry.frame))
            .max();
        self.progress = Progress::Latest;
    }

    /// The message and group form one observation. Never combine an earlier
    /// diagnosis, another target's group reads, or a metadata-only get.
    pub(in crate::next) fn select_delivery(&mut self, index: Option<usize>, group: &str) -> Result<(), Error> {
        if index.is_none() || self.header.message_group.as_deref() != Some(group) {
            return Err(Error::NotRecorded(vec!["message delivery for the selected group"]));
        }
        self.select(index, Verb::Why);
        self.exact_delivery = true;
        if self.selected_round.is_none() {
            return Err(Error::NotRecorded(vec!["message delivery"]));
        }
        Ok(())
    }

    pub(in crate::next) fn select_growth(&mut self, target: Option<usize>) {
        self.select(target, Verb::Ls(Kind::Queues));
        self.progress = Progress::First;
    }

    pub(in crate::next) fn scope(&self, max_calls: usize) -> Result<Scope, Error> {
        Ok(Scope {
            cluster: self.header.cluster.clone(),
            masters: self.header.masters.clone(),
            without_master: BTreeSet::new(),
            now_millis: self
                .selected_round
                .map(|(time, _)| time)
                .or(self.observed)
                .ok_or(Error::Unavailable("not recorded: no sample at the requested time"))?,
            health: if self.header.environment.is_some() {
                HealthInventory::Registered
            } else {
                HealthInventory::Observed
            },
            source: Source::Recording,
            remaining: max_calls,
            truncated: false,
        })
    }

    /// Reading the latest value of each method is valid at a cutoff. Assigning
    /// all values to the same transition window also requires one round clock.
    pub(in crate::next) fn single_round(&self) -> bool {
        !self.mixed_rounds
    }

    /// Commands can translate query errors into unknown evidence. Missing
    /// data must still be reported, even with --allow-unknown.
    pub(in crate::next) fn finish<T>(&self, result: Result<T, Error>) -> Result<T, Error> {
        if self.invalid {
            Err(INVALID)
        } else if !self.missing.is_empty() {
            Err(Error::NotRecorded(self.missing.iter().copied().collect()))
        } else if self.exhausted {
            Err(Error::Budget)
        } else {
            result
        }
    }

    fn lookup(&mut self, name: &'static str, request: &Value) -> Option<&Entry> {
        let entries = self.index.get(name)?.get(request)?;
        if self.exact_delivery {
            let (_, frame) = self.selected_round?;
            return entries
                .iter()
                .filter(|entry| entry.frame == frame && entry.matches(self.selected))
                .max_by_key(|entry| entry.start);
        }
        let latest = entries
            .iter()
            .filter(|e| self.selected_round.is_none_or(|(time, _)| e.observed <= time))
            .max_by_key(|e| (e.start, e.observed))?;
        let round = latest.observed;
        // A capture can issue the same request for several verbs and targets
        // in one round. Preserve the evidence that the selected verb saw.
        let mut matching = entries
            .iter()
            .filter(|e| e.observed == round && e.matches(self.selected));
        if name == "query_pinned_consumer_progress" {
            // Never manufacture a second sample by reusing the first, or
            // take one from another round or a subsequent diagnosis.
            match self.progress {
                Progress::First => {
                    let first = matching.next()?;
                    self.progress = Progress::After {
                        observed: first.observed,
                        target: first.target,
                        position: first.position,
                    };
                    return Some(first);
                }
                Progress::After {
                    observed,
                    target,
                    position,
                } => {
                    return matching.find(|e| e.observed == observed && e.target == target && e.position > position);
                }
                Progress::Latest => {}
            }
        }
        matching.max_by_key(|e| e.start).or(Some(latest))
    }

    fn read<T>(
        &mut self,
        name: &'static str,
        key: serde_json::Result<Value>,
        remaining: Option<&mut usize>,
        decode: impl FnOnce(Value) -> serde_json::Result<T>,
    ) -> AdminResult<T> {
        let request = key.map_err(|_| self.invalid_read())?;
        let selected = self.selected_round.map(|(time, _)| time).or(self.observed);
        let Some(entry) = self.lookup(name, &request) else {
            self.missing.insert(name);
            return Err(AdminError::operation_failed("replay", "not recorded"));
        };
        if let (Some(cost), Some(budget)) = (entry.cost, remaining) {
            let Some(left) = budget.checked_sub(cost) else {
                self.exhausted = true;
                return Err(AdminError::invalid_argument(
                    "remaining_calls",
                    "insufficient replay budget",
                ));
            };
            *budget = left;
        }
        let different = selected != Some(entry.observed);
        let reply = entry.reply.clone();
        self.mixed_rounds |= different;
        decode(reply?).map_err(|_| self.invalid_read())
    }

    fn invalid_read(&mut self) -> AdminError {
        self.invalid = true;
        AdminError::operation_failed("replay", "invalid recorded read")
    }
}

macro_rules! decode {
    (cluster_consumer_inventory) => {
        Inventory::deserialize
    };
    ($method:ident) => {
        serde_json::from_value
    };
}

macro_rules! replay {
    ($($module:ident::$capability:ident {
        $($method:ident($($arg:ident: $ty:ty),*) -> $out:ty;)+
    })+) => {
        $(impl $module::$capability for RecordedReads {
            $(fn $method<'a>(&'a mut self, $($arg: $ty),*) -> AdminFuture<'a, $out> {
                Box::pin(async move {
                    let key = arguments([$( (stringify!($arg), to_value($arg)) ),*]);
                    self.read(method_name!($module, $method), key, None, decode!($method))
                })
            })+
        })+
    };
}

read_methods!(replay);

impl broker_lag::BrokerLagQueryAdmin for RecordedReads {
    fn query_broker_lag<'a>(
        &'a mut self,
        request: &'a broker_lag::QueryBrokerLagRequest,
        remaining_calls: &'a mut usize,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<broker_lag::GroupLagRow>>> {
        Box::pin(async move {
            self.read(
                "query_broker_lag",
                lag_arguments(request),
                Some(remaining_calls),
                serde_json::from_value,
            )
        })
    }
}
