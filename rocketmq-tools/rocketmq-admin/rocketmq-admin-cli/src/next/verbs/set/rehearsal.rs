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

//! A rehearsal owns a local session. Authorize writes only on that session,
//! using the same plan, preflight, journal, conditional writes and read-back as set.
use rocketmq_admin_core::core::config_state::ConditionalObject;
use rocketmq_admin_core::named_context::NamedContext;
use serde_json::{Value, json};

use super::super::{
    change,
    lab::{self, BROKER, Session},
    offset,
};
use super::{
    Address, Error, Format, Object, Plan, Request, RuntimeConfig, Set, Target, apply, log_level, with_change_client,
    with_preview_client,
};
use crate::next::ops::Outcome;

pub(super) fn run(options: &Set, runtime: RuntimeConfig) -> Result<i32, Error> {
    if options.apply || options.expect.is_some() || options.review.is_some() || options.annotation.has_note() {
        return Err(Error::Usage(
            "Use --rehearse without live confirmation, review or note options.",
        ));
    }
    let source = change::registered(
        &options.address,
        options.context.clone(),
        options.context_file.clone(),
        options.cluster.clone(),
    )?;
    let broker = source_broker(options, &source)?;
    if options.logger.is_some()
        || options.duration.is_some()
        || options.fields.iter().any(|s| s.starts_with("log-level="))
    {
        return log_level::rehearse(options, runtime, &source, broker);
    }
    if options.fields.iter().any(|s| s.starts_with("offset=")) {
        return rewind(options, runtime, &source, broker);
    }
    let request = options.request()?;
    request.require_supported()?;
    let object = &request.object;
    let objects = match object {
        ConditionalObject::RequestMode { topic, group } => vec![
            ConditionalObject::Topic(topic.clone()),
            ConditionalObject::Group(group.clone()),
            object.clone(),
        ],
        _ => vec![object.clone()],
    };
    let lab = Session::start(
        runtime.clone(),
        &source,
        broker,
        &objects,
        request.order_check(),
        options.max_calls,
        false,
    )?;
    let local = match object {
        ConditionalObject::Broker => format!("lab:broker/{BROKER}/config"),
        _ => format!("lab:{}", options.address.object()),
    };
    let local: Address = local.parse().map_err(|_| Error::Usage("Invalid lab address."))?;
    let local_request = options.request_for(&local, &[])?;
    let data = configure(runtime, options, &lab, &local_request)?;
    let mut label = options.address.object().to_string();
    if let Some(facet) = options.address.facet() {
        label.push('/');
        label.push_str(facet);
    }
    lab.report(options.output, &label, options.topic.as_deref(), data)
}

fn source_broker(options: &Set, source: &NamedContext) -> Result<String, Error> {
    let chosen = match options.brokers.as_slice() {
        [] => None,
        [name] => Some(name.as_str()),
        _ => return Err(Error::Usage("A rehearsal uses exactly one source Broker.")),
    };
    if let Object::Broker { name, id } = options.address.object() {
        if id.is_some_and(|id| id != 0) || chosen.is_some_and(|pin| pin != name) {
            return Err(Error::Usage("Choose the same primary Broker as the address."));
        }
        return lab::select(source, Some(name));
    }
    lab::select(source, chosen)
}

fn rewind(options: &Set, runtime: RuntimeConfig, source: &NamedContext, broker: String) -> Result<i32, Error> {
    let invalid = Error::Usage("Rehearse one offset=TIME on a group with --topic TOPIC.");
    let ([field], Object::Group(group), Some(topic)) = (
        options.fields.as_slice(),
        options.address.object(),
        options.topic.as_deref(),
    ) else {
        return Err(invalid);
    };
    if options.address.has_facet() {
        return Err(invalid);
    }
    let instant = field.strip_prefix("offset=").ok_or(invalid)?;
    offset::validate_rehearsal(source, group, topic, instant)?;
    let objects = [
        ConditionalObject::Topic(topic.into()),
        ConditionalObject::Group(group.clone()),
    ];
    let lab = Session::start(
        runtime.clone(),
        source,
        broker,
        &objects,
        None,
        options.max_calls,
        false,
    )?;
    let local = offset::Options {
        apply: true,
        expect: false,
        limit: options.max_calls,
        annotation: &options.annotation,
        file: Some(lab.file()),
        format: Format::Json,
    };
    let data = offset::rehearse(runtime, &lab, local, group, topic, instant)?;
    lab.report(options.output, &options.address.object().to_string(), Some(topic), data)
}

fn configure(runtime: RuntimeConfig, options: &Set, lab: &Session, request: &Request) -> Result<Value, Error> {
    let limit = options.max_calls;
    request.reserve_apply(lab.context(), limit)?;
    let before = lab.read(runtime.clone(), &request.object, limit)?;
    let target = Target::Registered(lab.context().clone());
    let plan = with_preview_client(runtime.clone(), |client| Plan::preview(client, &target, request, limit))
        .map_err(|_| Error::Unavailable("Could not finish the local preview."))??;
    plan.require_executable()?;
    // Conditional set requires a matching NameServer order map. Only the
    // disposable NameServer may receive this preparatory write. Report what
    // the source still needs, because the local result cannot show it.
    let mut source_order = None;
    if let ConditionalObject::Topic(topic) = &request.object {
        let (row, _) = plan.observed(BROKER).ok_or(Error::InventoryChanged)?;
        let desired = |key: &str| {
            row.fields
                .get(key)
                .map_or_else(|| before[key].clone(), |field| json!(field.target))
        };
        let ordered = desired("order").as_bool().ok_or(Error::InventoryChanged)?;
        if ordered || before["order"] == true {
            let count = desired("write-queues")
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or(Error::InventoryChanged)?;
            lab.order(runtime.clone(), topic, ordered, count)?;
            // The same rule as the live preflight. Other fields leave the map alone.
            if row.fields.contains_key("order") || ordered && row.fields.contains_key("write-queues") {
                source_order = lab.order_entry(ordered.then_some(count));
            }
        }
    }
    let (recorded, clean) = with_change_client(runtime.clone(), |client| {
        apply::run(
            client,
            lab.context(),
            request,
            options,
            lab.file(),
            plan.digest(),
            plan.digest().full(),
        )
    })
    .map_err(|_| Error::Unavailable("The local change runtime failed."))?;
    let record = recorded?;
    if let Some(reason) = record.output.stopped {
        return Err(Error::Unavailable(reason));
    }
    if !clean
        || !record.saved
        || !record
            .output
            .brokers
            .get(BROKER)
            .is_some_and(|row| matches!(row.outcome, Outcome::Verified | Outcome::Unchanged))
    {
        return Err(Error::Unavailable("Could not verify the local change and receipt."));
    }
    let after = lab.read(runtime, &request.object, limit)?;
    let (row, _) = plan.observed(BROKER).ok_or(Error::InventoryChanged)?;
    if row
        .fields
        .iter()
        .any(|(name, field)| after[name] != json!(field.target))
    {
        return Err(Error::Unavailable(
            "Local read-back differs from the requested configuration.",
        ));
    }
    let mut data = json!({"before":before,"after":after});
    if let Some(entry) = source_order {
        data["orderEntry"] = entry;
    }
    Ok(data)
}
