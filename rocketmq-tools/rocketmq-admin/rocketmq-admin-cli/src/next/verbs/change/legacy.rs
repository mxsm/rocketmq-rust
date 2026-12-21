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

//! Read-only guidance for changes outside the conditional Broker contract.
//! No credentials, values or arbitrary resource names are copied to output.

use super::*;
use crate::next::address::{Address, NameServer, Object};
use crate::next::render::{self, Format, Identity, Report};
use crate::next::target::write_result;
use serde_json::json;

pub(in crate::next) fn guide(
    verb: &'static str,
    context: &NamedContext,
    address: &Address,
    legacy: &'static str,
    apply: bool,
    format: Format,
) -> Result<i32, Error> {
    if apply {
        return Err(Error::LegacyCommand(legacy));
    }
    let kind = match address.object() {
        Object::User(_) => "user",
        Object::Acl(_) => "acl",
        Object::Controller(_) => "controller",
        Object::NameServer(_) => "ns",
        Object::Broker { .. } => "broker",
        Object::Topic(_) => "topic",
        Object::Group(_) => "group",
        _ => return Err(Error::Usage("Unsupported operation.")),
    };
    let scope = Identity {
        context: Some(context.name().into()),
        cluster: context.request().cluster().into(),
        registered: true,
    };
    let digest = Digest::of(&(verb, context.name(), &scope.cluster, address.to_string(), legacy))?;
    Ok(match format {
        Format::Table => write_result(
            &format!(
                "PLAN  {}  nothing has been written\n  Context  {}  cluster {}\n  Action   {verb} {kind}\n  Undo     unavailable\nBLOCKED  Preview only. Review the legacy command before use.\n  rocketmq-rs mqadmin-rs help {legacy}\n",
                digest.short(),
                context.name(),
                scope.cluster
            ),
            0,
        ),
        Format::Json => render::comparison(
            verb,
            scope,
            json!({"object":kind,"digest":digest.short(),
            "undo":"unavailable","blocked":true,"applyAvailable":false,"legacyCommand":legacy}),
            Report::default(),
            0,
        ),
    })
}

pub(in crate::next) fn set_legacy(address: &Address, fields: &[String]) -> Option<&'static str> {
    match (address.object(), address.facet()) {
        (Object::User(_), None) => Some("updateUser"),
        (Object::Acl(_), None) => Some("updateAcl"),
        (Object::Controller(_), Some("config")) => Some("updateControllerConfig"),
        (Object::NameServer(NameServer::Config), None)
        | (Object::NameServer(NameServer::Endpoint(_)), Some("config")) => Some("updateNamesrvConfig"),
        (Object::Topic(_), Some("order")) => Some("updateOrderConf"),
        (Object::NameServer(NameServer::KeyValue { .. }), None) => Some("updateKvConfig"),
        (Object::Broker { .. }, None) if fields.len() == 1 => match fields[0].as_str() {
            "writable=true" => Some("addWritePerm"),
            "writable=false" => Some("wipeWritePerm"),
            _ => None,
        },
        _ => None,
    }
}
