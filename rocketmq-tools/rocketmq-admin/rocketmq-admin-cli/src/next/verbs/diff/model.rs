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

//! Compare typed observations before formatting. In particular, two missing
//! reads are not evidence of equality and large counters never pass through f64.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;

use crate::next::Address;
use crate::next::address::{Message, Object};
use crate::next::reads::Error;
use crate::next::render::{Cell, Record};

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(super) struct Key {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) broker: Option<String>,
    pub(super) field: String,
}

const OBSERVATION: &str = "observation";
const EXISTS: &str = "exists";

/// The default is an observation that could not be made. It proves nothing,
/// not even that the object was absent.
#[derive(Default)]
pub(super) struct Fields {
    values: BTreeMap<Key, Cell>,
    logical: Option<String>,
    absent: Option<&'static str>,
}

impl Fields {
    /// A complete read established that the object does not exist.
    pub(super) fn absent(reason: &'static str) -> Self {
        Self {
            absent: Some(reason),
            ..Self::default()
        }
    }

    pub(super) fn absence(&self) -> Option<&'static str> {
        self.absent
    }

    fn exists(&self) -> &Cell {
        if self.absent.is_some() {
            &Cell::Bool(false)
        } else if self.values.keys().any(|key| key.field != OBSERVATION) {
            &Cell::Bool(true)
        } else {
            &Cell::Unknown
        }
    }

    pub(super) fn from_rows(rows: Vec<Record>) -> Self {
        let logical = rows
            .first()
            .filter(|row| row.address.starts_with("msg/"))
            .map(|row| row.address.clone());
        let mut fields = Self {
            logical,
            ..Self::default()
        };
        for row in rows {
            let broker = row.broker_name().map(str::to_owned);
            // One client ID can occur in multiple groups. Align observations
            // by membership, not by their order in the broker response.
            let membership = match row.fields.get("group") {
                Some(Cell::Text(group)) if row.address.starts_with("client/") => Some(group.clone()),
                _ => None,
            };
            for (field, mut value) in row.fields {
                if let Cell::List(items) = &mut value {
                    items.sort_unstable();
                    items.dedup();
                }
                let key = Key {
                    broker: broker.clone(),
                    field: membership
                        .as_ref()
                        .map_or_else(|| field.to_owned(), |name| format!("group/{name}/{field}")),
                };
                // An ambiguous duplicate cannot be resolved by taking the last one.
                fields
                    .values
                    .entry(key)
                    .and_modify(|old| {
                        if old != &value {
                            *old = Cell::Unknown;
                        }
                    })
                    .or_insert(value);
            }
        }
        if fields.values.is_empty() {
            fields.incomplete();
        }
        fields
    }

    pub(super) fn display_address(&self, address: &Address) -> String {
        // get verifies the logical position. A physical ID encodes a broker endpoint.
        if matches!(address.object(), Object::Message(Message::Id(_))) {
            return self.logical.clone().unwrap_or_else(|| "msg".into());
        }
        address.to_string()
    }

    pub(super) fn incomplete(&mut self) {
        self.values.insert(
            Key {
                broker: None,
                field: OBSERVATION.into(),
            },
            Cell::Unknown,
        );
    }

    fn value(&self, key: &Key) -> &Cell {
        if let Some(value) = self.values.get(key) {
            return value;
        }
        if key.broker.is_none() && key.field == EXISTS {
            return self.exists();
        }
        if self.absent.is_some() && key.field != OBSERVATION {
            return if key.field == "configured" {
                &Cell::Bool(false)
            } else {
                &Cell::Null
            };
        }
        // Only a successful inventory can establish that a configuration
        // did not exist. A failed broker or an absent source stays unknown.
        if key.broker.is_some()
            && key.field != "lag"
            && self.values.get(&Key {
                broker: key.broker.clone(),
                field: "configured".into(),
            }) == Some(&Cell::Bool(false))
        {
            return &Cell::Null;
        }
        &Cell::Unknown
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Status {
    Same,
    Changed,
    Unknown,
}

#[derive(Serialize)]
pub(super) struct Window {
    pub(super) from: String,
    pub(super) to: String,
}

#[derive(Serialize)]
pub(super) struct Row {
    #[serde(flatten)]
    pub(super) key: Key,
    pub(super) status: Status,
    pub(super) before: Cell,
    pub(super) after: Cell,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) added: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) removed: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) between: Option<Window>,
}

fn compare(before: &Cell, after: &Cell) -> Status {
    if matches!(before, Cell::Unknown) || matches!(after, Cell::Unknown) {
        Status::Unknown
    } else if before == after {
        Status::Same
    } else {
        Status::Changed
    }
}

impl Row {
    fn new(key: Key, before: &Cell, after: &Cell) -> Self {
        let status = compare(before, after);
        let mut added = Vec::new();
        let mut removed = Vec::new();
        if let (Status::Changed, Cell::List(left), Cell::List(right)) = (status, before, after) {
            added.extend(right.iter().filter(|s| left.binary_search(s).is_err()).cloned());
            removed.extend(left.iter().filter(|s| right.binary_search(s).is_err()).cloned());
        }
        Self {
            key,
            status,
            before: before.clone(),
            after: after.clone(),
            added,
            removed,
            between: None,
        }
    }

    fn needs_window(&self) -> bool {
        self.status == Status::Changed && self.between.is_none()
    }
}

pub(super) fn stamp(t: i64) -> Result<String, Error> {
    DateTime::<Utc>::from_timestamp_millis(t)
        .filter(|date| (0..=9999).contains(&chrono::Datelike::year(date)))
        .map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true))
        .ok_or(Error::Unavailable("Invalid observation time."))
}

pub(super) struct Comparison {
    pub(super) rows: Vec<Row>,
}

impl Comparison {
    pub(super) fn new(left: &Fields, right: &Fields) -> Self {
        let existence = (left.absent.is_some() != right.absent.is_some()).then(|| Key {
            broker: None,
            field: EXISTS.into(),
        });
        let keys: BTreeSet<_> = left.values.keys().chain(right.values.keys()).collect();
        let rows = existence
            .iter()
            .chain(keys)
            .map(|key| Row::new(key.clone(), left.value(key), right.value(key)))
            .collect();
        Self { rows }
    }

    pub(super) fn exit(&self) -> i32 {
        if self.rows.iter().any(|r| r.status == Status::Unknown) {
            70
        } else {
            i32::from(self.rows.iter().any(|r| r.status == Status::Changed))
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.rows.iter().any(Row::needs_window)
    }

    // Stop at the first observed transition per field. Never bridge a
    // missing observation or claim to know an exact mutation timestamp.
    pub(super) fn step(&mut self, (t1, a): (i64, &Fields), (t2, b): (i64, &Fields)) -> Result<(), Error> {
        if t1 < t2 {
            for row in self.rows.iter_mut().filter(|r| r.needs_window()) {
                if compare(a.value(&row.key), b.value(&row.key)) == Status::Changed {
                    row.between = Some(Window {
                        from: stamp(t1)?,
                        to: stamp(t2)?,
                    });
                }
            }
        }
        Ok(())
    }
}
