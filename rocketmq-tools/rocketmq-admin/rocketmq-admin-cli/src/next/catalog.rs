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

//! Offline discovery from the parser and the query planner. Only project
//! public syntax. Argument defaults may contain values from the environment.

use std::collections::BTreeMap;
use std::fmt::Write;

use clap::{Command, ValueEnum};
use serde::Serialize;
use serde_json::{Map, Value, json};

use super::columns::{Kind, Read, UNITS, calls};
use super::filter::DEFAULT_MAX_CALLS;
use super::query::command_tree;
use crate::commands::task::{Status, StatusExt};
use crate::entry::forwarded_task;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Argument {
    name: String,
    // Positional syntax may contain placeholders. Only literal choices
    // belong in the machine-readable values list.
    #[serde(skip)]
    syntax: Option<String>,
    flags: Vec<String>,
    required: bool,
    takes_value: bool,
    values: Vec<String>,
}

#[derive(Serialize)]
struct Verb {
    name: String,
    effect: &'static str,
    arguments: Vec<Argument>,
    subcommands: Vec<Verb>,
}

fn arguments(command: &Command) -> Vec<Argument> {
    command
        .get_arguments()
        .filter(|arg| !arg.is_hide_set())
        .map(|arg| {
            let short = arg
                .get_short_and_visible_aliases()
                .into_iter()
                .flatten()
                .map(|name| format!("-{name}"));
            let long = arg
                .get_long_and_visible_aliases()
                .into_iter()
                .flatten()
                .map(|name| format!("--{name}"));
            Argument {
                name: arg.get_id().to_string(),
                syntax: arg
                    .get_value_names()
                    .and_then(|names| names.first())
                    .filter(|name| name.contains('/'))
                    .map(ToString::to_string),
                flags: short.chain(long).collect(),
                required: arg.is_required_set(),
                takes_value: arg.get_action().takes_values(),
                values: arg
                    .get_possible_values()
                    .into_iter()
                    .filter(|value| !arg.is_hide_possible_values_set() && !value.is_hide_set())
                    .map(|value| value.get_name().to_owned())
                    .collect(),
            }
        })
        .collect()
}

fn verbs(command: &Command, inherited: Option<&'static str>) -> Vec<Verb> {
    command
        .get_subcommands()
        .filter(|child| !child.is_hide_set() && child.get_name() != "help")
        .map(|child| {
            // Compatibility commands keep their own dispatch and permission
            // checks. Never advertise a forwarded command as a safe read.
            let effect = match (inherited, child.get_name()) {
                (None, "set" | "undo" | "new" | "rm" | "run" | "lab") => "write",
                (None, "ls" | "get" | "refs" | "why" | "diff" | "wait" | "watch" | "record" | "tail") => "read",
                (None, "catalog" | "completion") => "local",
                (Some(_), "clean-ops") if command.get_name() == "run" => "local",
                (Some(_), "clean-metadata" | "elect") if command.get_name() == "run" => "read",
                (Some(_), "pack") if command.get_name() == "record" => "local",
                (Some(effect), name) if !forwarded_task(command.get_name(), Some(name)) => effect,
                _ => "compatibility",
            };
            Verb {
                name: child.get_name().to_owned(),
                effect,
                arguments: arguments(child),
                subcommands: verbs(child, Some(effect)),
            }
        })
        .collect()
}

fn syntax() -> (Vec<Argument>, Vec<Verb>) {
    let mut root = command_tree();
    root.build();
    (arguments(&root), verbs(&root, None))
}

fn kinds() -> impl Iterator<Item = (String, Kind)> {
    Kind::value_variants().iter().copied().filter_map(|kind| {
        let name = kind.to_possible_value()?;
        (!name.is_hide_set()).then(|| (name.get_name().to_owned(), kind))
    })
}

fn reads(reads: &[Read]) -> Vec<Value> {
    reads
        .iter()
        .map(|read| json!({"method": read.method(), "cost": read.unit().label()}))
        .collect()
}

pub(super) fn columns(kind: Kind) -> Value {
    Value::Array(
        kind.columns()
            .iter()
            .map(|column| {
                json!({
                    "name": column.name,
                    "type": column.datatype,
                    "cost": calls(column.reads),
                    "reads": reads(column.reads),
                })
            })
            .collect(),
    )
}

fn exit_codes() -> BTreeMap<i32, &'static str> {
    BTreeMap::from([
        (Status::Complete.exit(), "success"),
        (
            1,
            "differences found by diff or confirmed cause with why --fail-on cause",
        ),
        (Status::Invalid.exit(), "invalid arguments or budget"),
        (Status::NotFound.exit(), "not found"),
        (
            Status::Failed.exit(),
            "software failure or unknown result, including when diff cannot compare",
        ),
        (Status::Timeout.exit(), "timeout"),
        (Status::Denied.exit(), "denied"),
        (Status::Cancelled.exit(), "cancelled"),
    ])
}

pub(super) fn data() -> Value {
    let (arguments, verbs) = syntax();
    let mut fields = Map::new();
    let mut inventory = Map::new();
    for (name, kind) in kinds() {
        fields.insert(name.clone(), columns(kind));
        inventory.insert(
            name,
            json!({
                "plain": reads(kind.inventory_for(false)),
                "filtered": reads(kind.inventory_for(true)),
            }),
        );
    }
    json!({
        "arguments": arguments,
        "verbs": verbs,
        "columns": fields,
        "inventory": inventory,
        "units": UNITS,
        "defaultMaxCalls": DEFAULT_MAX_CALLS,
        "exitCodes": exit_codes(),
    })
}

fn synopsis(arguments: &[Argument]) -> String {
    arguments
        .iter()
        .map(|arg| {
            if arg.flags.is_empty() {
                format!("<{}>", arg.syntax.as_deref().unwrap_or(&arg.name))
            } else {
                arg.flags.join("/")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn write_verbs(text: &mut String, prefix: &str, verbs: &[Verb]) {
    for verb in verbs {
        let path = format!("{prefix}{}", verb.name);
        let _ = writeln!(text, "{path:<24} {:<15} {}", verb.effect, synopsis(&verb.arguments));
        if !verb.subcommands.is_empty() {
            write_verbs(text, &format!("{path} "), &verb.subcommands);
        }
    }
}

pub(super) fn table() -> String {
    let (arguments, verbs) = syntax();
    let mut text = format!(
        "OPTIONS  {}\n\n{:<24} {:<15} ARGUMENTS\n",
        synopsis(&arguments),
        "VERB",
        "EFFECT"
    );
    write_verbs(&mut text, "", &verbs);
    let _ = writeln!(text, "\nDefault call budget  {DEFAULT_MAX_CALLS}");
    for (name, kind) in kinds() {
        let _ = write!(text, "\n{name}\n{}", kind.table());
    }
    text.push_str("\nEXIT  MEANING\n");
    for (code, meaning) in exit_codes() {
        let _ = writeln!(text, "{code:>4}  {meaning}");
    }
    text
}
