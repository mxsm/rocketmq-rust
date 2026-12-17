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

//! Scalar grammar shared by wire decoding and operator-approved projections.

use std::collections::BTreeSet;

use serde_json::{json, Value};

use super::{valid_target, valid_topic};

const MAX_ITEMS: usize = 64;
const MAX_TEXT: usize = 4096;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Kind {
    Name,
    Topic,
    Names,
    Topics,
    Subject,
    Subjects,
    Resource,
    Resources,
    Actions,
    Order,
    Ids,
    Decimal,
    PositiveDecimal,
    Choice(&'static [&'static str]),
    List(&'static [&'static str]),
    Flag,
    Number(u64, u64),
}

impl Kind {
    pub(super) fn schema(self) -> Value {
        use Kind::*;
        let pattern = match self {
            Flag => return json!({"type":"boolean"}),
            Choice(values) => return json!({"type":"string", "enum":values}),
            Name => r"^[a-zA-Z0-9._%-]{1,128}$",
            Topic => r"^[a-zA-Z0-9_%|-]{1,127}$",
            Names => r"^[a-zA-Z0-9._%-]+(,[a-zA-Z0-9._%-]+)*$",
            Topics => r"^[a-zA-Z0-9_%|-]+(,[a-zA-Z0-9_%|-]+)*$",
            Subject => r"^User:[a-zA-Z0-9._%-]{1,128}$",
            Subjects => r"^User:[a-zA-Z0-9._%-]+(,User:[a-zA-Z0-9._%-]+)*$",
            Resource => r"^(\*|(Topic|Group|Cluster|Namespace):[a-zA-Z0-9._%|*-]+)$",
            Resources => r"^[a-zA-Z0-9._%|*,:-]+$",
            Actions => r"^[A-Za-z]+(,[A-Za-z]+)*$",
            Order => r"^[a-zA-Z0-9._%-]+:[0-9]+(;[a-zA-Z0-9._%-]+:[0-9]+)*$",
            Ids => r"^[0-9]+(;[0-9]+)*$",
            Decimal => r"^(0|[1-9][0-9]*)$",
            PositiveDecimal => r"^[1-9][0-9]*$",

            List(values) => {
                let choices = values.join("|");
                return json!({"type":"string", "maxLength":MAX_TEXT, "pattern":format!("^({choices})(;({choices}))*$")});
            }
            Number(min, max) => return json!({"type":"integer", "minimum":min, "maximum":max}),
        };
        json!({"type":"string", "maxLength":MAX_TEXT, "pattern":pattern})
    }

    pub(super) fn scalar(self, value: &str) -> Option<Value> {
        use Kind::*;
        if value.is_empty() || value.len() > MAX_TEXT {
            return None;
        }
        let valid = match self {
            Flag => return value.parse::<bool>().ok().map(Value::Bool),
            Choice(values) => values.contains(&value),
            Name => valid_target(value),
            Topic => valid_topic(value),
            Names => list(value, ',', valid_target),
            Topics => list(value, ',', valid_topic),
            Subject => subject(value),
            Subjects => list(value, ',', subject),
            Resource => resource(value),
            Resources => list(value, ',', resource),
            Actions => list(value, ',', |action| {
                matches!(
                    action.to_ascii_uppercase().as_str(),
                    "ALL"
                        | "ANY"
                        | "PUB"
                        | "SUB"
                        | "CREATE"
                        | "UPDATE"
                        | "DELETE"
                        | "GET"
                        | "LIST"
                        | "PUBLISH"
                        | "SUBSCRIBE"
                        | "DESCRIBE"
                        | "MANAGE"
                )
            }),
            Order => {
                let mut names = BTreeSet::new();
                list(value, ';', |entry| {
                    entry.split_once(':').is_some_and(|(broker, count)| {
                        valid_target(broker)
                            && names.insert(broker)
                            && decimal(count).is_some_and(|n| (1..=128).contains(&n))
                    })
                })
            }
            Ids => list(value, ';', |part| {
                decimal(part).is_some_and(|n| i64::try_from(n).is_ok())
            }),
            Decimal => decimal(value).is_some(),
            PositiveDecimal => decimal(value).is_some_and(|n| n > 0),
            List(values) => list(value, ';', |item| values.contains(&item)),
            Number(min, max) => {
                let n = decimal(value)?;
                return (min..=max).contains(&n).then(|| Value::from(n));
            }
        };
        valid.then(|| Value::String(value.to_owned()))
    }
}

fn decimal(value: &str) -> Option<u64> {
    value.parse().ok().filter(|v: &u64| v.to_string() == value)
}

fn list<'a>(value: &'a str, delimiter: char, mut valid: impl FnMut(&'a str) -> bool) -> bool {
    let mut seen = BTreeSet::new();
    value
        .split(delimiter)
        .all(|item| seen.len() < MAX_ITEMS && seen.insert(item) && valid(item))
}

fn subject(value: &str) -> bool {
    value.strip_prefix("User:").is_some_and(valid_target)
}

fn resource(value: &str) -> bool {
    value == "*"
        || value.split_once(':').is_some_and(|(kind, item)| {
            let name = item.strip_suffix('*').unwrap_or(item);
            match kind {
                "Topic" | "Group" => item == "*" || valid_topic(name),
                "Cluster" | "Namespace" => item == "*" || valid_target(name),
                _ => false,
            }
        })
}
