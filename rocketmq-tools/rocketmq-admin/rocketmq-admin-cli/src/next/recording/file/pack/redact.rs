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

//! Per-pack, domain-separated aliases. Keep the order of logical names so
//! request batches, tie breaks and leader selection still replay correctly.

mod calls;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::net::SocketAddr;

use aho_corasick::AhoCorasick;
use rocketmq_admin_core::core::broker::canonical_remoting_endpoint;
use rocketmq_admin_core::core::queue::QueueRef;
use rocketmq_admin_core::read_client_adapter::{SnapshotField, SnapshotMapping};
use rocketmq_model::message::id::format_offset_msg_id;
use rocketmq_protocol::common::message::message_decoder::decode_message_id;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::Error;
use crate::next::Address;
use crate::next::address::{Message, Object};
use crate::next::recording::file::Header;

const UNSAFE: Error = Error::Unavailable("Cannot safely redact this recording. No pack was published.");
const RESIDUAL: Error = Error::Unavailable("An original identifier remains after redaction. No pack was published.");

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Role {
    Environment,
    Cluster,
    Broker,
    Group,
    Topic,
    Client,
    Zone,
    Endpoint,
    Message,
}

#[derive(Default)]
pub(super) struct Names {
    values: BTreeMap<Role, BTreeSet<String>>,
    originals: BTreeSet<String>,
}

pub(super) struct Aliases(BTreeMap<Role, BTreeMap<String, String>>);

impl Names {
    fn include(&mut self, value: &str) -> Result<(), Error> {
        if value.is_empty() {
            return Err(UNSAFE);
        }
        if self.originals.insert(value.to_owned())
            && (value.contains(['"', '\\']) || value.chars().any(char::is_control))
        {
            let json = serde_json::to_string(value).map_err(|_| UNSAFE)?;
            self.originals.insert(json[1..json.len() - 1].to_owned());
        }
        Ok(())
    }

    pub(super) fn seal(&self) -> Result<Aliases, Error> {
        let mut key = Zeroizing::new([0u8; 32]);
        key[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        key[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        let mapping = SnapshotMapping::try_new(&key).map_err(|_| UNSAFE)?;
        // Rotate the synthetic socket space independently on each export.
        // Never derive this public starting point from the private MAC key.
        const SOCKETS: usize = 254 * (65_536 - 1024);
        let start = Uuid::new_v4().as_fields().0 as usize % SOCKETS;
        let mut aliases = BTreeMap::new();
        for (&role, names) in &self.values {
            let mut entries = BTreeMap::new();
            for (i, value) in names.iter().enumerate() {
                let alias = match role {
                    Role::Endpoint => {
                        // Unique TEST-NET-1 sockets keep v1 endpoints and
                        // physical message identifiers parseable offline.
                        if i >= SOCKETS {
                            return Err(UNSAFE);
                        }
                        let socket = (start + i) % SOCKETS;
                        let port = 1024 + socket / 254;
                        format!("192.0.2.{}:{port}", 1 + socket % 254)
                    }
                    Role::Message => return Err(UNSAFE),
                    role => {
                        let (label, field) = match role {
                            Role::Cluster => ("cluster", SnapshotField::Cluster),
                            Role::Group => ("group", SnapshotField::Group),
                            Role::Topic => ("topic", SnapshotField::Topic),
                            Role::Broker => ("brk", SnapshotField::Broker),
                            Role::Environment => ("env", SnapshotField::Cluster),
                            Role::Client => ("client", SnapshotField::Group),
                            Role::Zone => ("zone", SnapshotField::Broker),
                            Role::Message | Role::Endpoint => return Err(UNSAFE),
                        };
                        let tag = mapping.pseudonym(field, &format!("{label}\0{value}"));
                        let (_, digest) = tag.split_once('-').ok_or(UNSAFE)?;
                        format!("{label}-{i:08x}-{}", digest.get(..24).ok_or(UNSAFE)?)
                    }
                };
                entries.insert(value.clone(), alias);
            }
            aliases.insert(role, entries);
        }
        Ok(Aliases(aliases))
    }

    pub(super) fn scanner(&self) -> Result<Scan, Error> {
        Scan::new(&self.originals)
    }
}

pub(super) struct Scan(AhoCorasick);

impl Scan {
    fn new(names: &BTreeSet<String>) -> Result<Self, Error> {
        AhoCorasick::new(names).map(Self).map_err(|_| UNSAFE)
    }

    pub(super) fn check(&self, reader: impl Read) -> Result<(), Error> {
        match self.0.stream_find_iter(reader).next() {
            None => Ok(()),
            Some(Ok(_)) => Err(RESIDUAL),
            Some(Err(_)) => Err(UNSAFE),
        }
    }
}

pub(super) enum Pass<'a> {
    Collect(&'a mut Names),
    Apply(&'a Aliases),
}

impl Pass<'_> {
    fn name(&mut self, role: Role, value: &str) -> Result<String, Error> {
        if let Self::Collect(names) = self {
            names.include(value)?;
        }
        if role == Role::Topic {
            for prefix in ["%RETRY%", "%DLQ%"] {
                if let Some(group) = value.strip_prefix(prefix) {
                    return Ok(format!("{prefix}{}", self.name(Role::Group, group)?));
                }
            }
        }
        if role == Role::Message {
            let decoded = decode_message_id(value).map_err(|_| UNSAFE)?;
            let socket = self.name(Role::Endpoint, &decoded.address.to_string())?;
            if matches!(self, Self::Collect(_)) {
                return Ok(value.to_owned());
            }
            let address = socket.parse::<SocketAddr>().map_err(|_| UNSAFE)?;
            return Ok(format_offset_msg_id(address.into(), decoded.offset).to_string());
        }
        // The master list may spell the same socket differently from
        // the address decoded from a physical message ID.
        let canonical;
        let key = if role == Role::Endpoint {
            canonical = canonical_remoting_endpoint(value).ok_or(UNSAFE)?;
            if let Self::Collect(names) = self {
                names.include(&canonical)?;
                for endpoint in [value, &canonical] {
                    let (host, _) = endpoint.rsplit_once(':').ok_or(UNSAFE)?;
                    names.include(host.trim_matches(['[', ']']))?;
                }
            }
            canonical.as_str()
        } else {
            value
        };
        match self {
            Self::Collect(names) => {
                names.values.entry(role).or_default().insert(key.to_owned());
                Ok(value.to_owned())
            }
            Self::Apply(aliases) => aliases.0.get(&role).and_then(|m| m.get(key)).cloned().ok_or(UNSAFE),
        }
    }

    fn queue(&mut self, queue: &mut QueueRef) -> Result<(), Error> {
        queue.topic = self.name(Role::Topic, &queue.topic)?;
        queue.broker_name = self.name(Role::Broker, &queue.broker_name)?;
        Ok(())
    }

    fn target(&mut self, target: &str) -> Result<String, Error> {
        let address = target.parse::<Address>().map_err(|_| UNSAFE)?;
        let mut object = address.object().clone();
        match &mut object {
            Object::Topic(name) => *name = self.name(Role::Topic, name)?,
            Object::Group(name) => *name = self.name(Role::Group, name)?,
            Object::Broker { name, .. } => *name = self.name(Role::Broker, name)?,
            Object::Cluster(name) => *name = self.name(Role::Cluster, name)?,
            Object::Client(id) => *id = self.name(Role::Client, id)?,
            Object::Queue(queue) | Object::Message(Message::Position { queue, .. }) => self.queue(queue)?,
            Object::Message(Message::Id(id)) => *id = self.name(Role::Message, id)?,
            Object::Environment
            | Object::Proxy(_)
            | Object::Lite { .. }
            | Object::Controller(_)
            | Object::NameServer(_)
            | Object::User(_)
            | Object::Acl(_)
            | Object::Operation(_) => return Err(UNSAFE),
        }
        let mut out = String::new();
        if let Some(env) = address.environment() {
            out.push_str(&self.name(Role::Environment, env)?);
            out.push(':');
        }
        out.push_str(&object.to_string());
        if let Some(facet) = address.facet() {
            out.push('/');
            out.push_str(facet);
        }
        out.parse::<Address>().map_err(|_| UNSAFE)?;
        Ok(out)
    }

    pub(super) fn header(&mut self, header: &mut Header) -> Result<(), Error> {
        header.cli_version = env!("CARGO_PKG_VERSION").to_owned();
        header.cluster = self.name(Role::Cluster, &header.cluster)?;
        if let Some(env) = &mut header.environment {
            *env = self.name(Role::Environment, env)?;
        }
        if let Some(group) = &mut header.message_group {
            *group = self.name(Role::Group, group)?;
        }
        for target in &mut header.targets {
            *target = self.target(target)?;
        }
        for (name, endpoint) in std::mem::take(&mut header.masters) {
            header
                .masters
                .insert(self.name(Role::Broker, &name)?, self.name(Role::Endpoint, &endpoint)?);
        }
        Ok(())
    }
}
