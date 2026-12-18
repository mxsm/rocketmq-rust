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

//! Local, pasteable object addresses. Parsing never opens a context or resolves a host.

use std::fmt;
use std::str::FromStr;

use rocketmq_admin_core::core::broker::is_valid_remoting_endpoint;
use rocketmq_admin_core::core::queue::QueueRef;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

#[cfg(test)]
mod tests;

/// Only the parser constructs addresses, so a facet always applies to its object.
/// Display preserves identifiers verbatim and normalizes decimal numbers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Address {
    env: Option<String>,
    object: Object,
    facet: Option<Facet>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Object {
    Environment,
    Topic(String),
    Group(String),
    Queue(QueueRef),
    Message(Message),
    Broker { name: String, id: Option<u64> },
    Client(String),
    Proxy(String),
    Lite { parent: String, child: String },
    Controller(String),
    NameServer(NameServer),
    Cluster(String),
    User(String),
    Acl(String),
    Operation(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Message {
    Id(String),
    Position { queue: QueueRef, offset: i64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum NameServer {
    Endpoint(String),
    Config,
    KeyValue { namespace: String, key: String },
}

/// Neither formatting nor debugging an error may reveal any part of the input.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct AddressError {
    segment: &'static str,
    expected: &'static str,
    alternatives: &'static [Facet],
}

impl fmt::Display for AddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid {}, expected {}", self.segment, self.expected)?;
        for facet in self.alternatives {
            write!(f, " or /{}", facet.name())?;
        }
        Ok(())
    }
}

impl std::error::Error for AddressError {}

fn invalid(segment: &'static str, expected: &'static str) -> AddressError {
    AddressError {
        segment,
        expected,
        alternatives: &[],
    }
}

impl Address {
    pub(crate) const SYNTAX: &'static str = "[env:]kind/name[/facet]";

    pub(super) fn environment(&self) -> Option<&str> {
        self.env.as_deref()
    }

    pub(super) fn object(&self) -> &Object {
        &self.object
    }

    pub(super) fn facet(&self) -> Option<&'static str> {
        self.facet.map(Facet::name)
    }

    pub(super) fn has_facet(&self) -> bool {
        self.facet.is_some()
    }
}

impl FromStr for Address {
    type Err = AddressError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        // Only the first component can carry an environment. Colons in endpoints,
        // queue numbers, ACL subjects and opaque identifiers belong to the object.
        let (prefix, tail) = split_component(input);
        let (env, kind) = match prefix.split_once(':') {
            Some((name, kind)) => (Some(environment(name)?), kind),
            None => (None, prefix),
        };
        if env.is_some() && kind.is_empty() && tail.is_none() {
            return Ok(Self {
                env,
                object: Object::Environment,
                facet: None,
            });
        }
        if kind.is_empty() {
            return Err(invalid("object kind", Self::SYNTAX));
        }
        let tail = tail.ok_or_else(|| invalid("object name", Self::SYNTAX))?;
        let (object, suffix) = Object::parse(kind, tail)?;
        let facet = suffix.map(|s| object.facet(s)).transpose()?;
        Ok(Self { env, object, facet })
    }
}

fn split_component(input: &str) -> (&str, Option<&str>) {
    input
        .split_once('/')
        .map_or((input, None), |(head, rest)| (head, Some(rest)))
}

// Match the lexical rules for NamedContext without consulting contexts.toml.
fn environment(name: &str) -> Result<String, AddressError> {
    if name.len() <= 64
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        Ok(name.into())
    } else {
        Err(invalid(
            "environment",
            "a context name such as prod: before the object kind",
        ))
    }
}

fn identifier(value: &str, segment: &'static str, expected: &'static str) -> Result<String, AddressError> {
    if value.is_empty() || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(invalid(segment, expected));
    }
    Ok(value.into())
}

fn name_segment(value: &str, segment: &'static str, expected: &'static str) -> Result<String, AddressError> {
    if value.contains(':') {
        return Err(invalid(segment, expected));
    }
    identifier(value, segment, expected)
}

fn topic(name: &str, segment: &'static str) -> Result<String, AddressError> {
    if !TopicValidator::validate_topic(name).valid() {
        return Err(invalid(segment, "a valid RocketMQ topic name such as OrderCreated"));
    }
    Ok(name.into())
}

fn broker(name: &str) -> Result<String, AddressError> {
    if name.contains([':', '@', '#']) || crate::validators::validate_broker_name(name).is_err() {
        return Err(invalid("broker name", "a logical name such as broker-b"));
    }
    identifier(name, "broker name", "a logical name such as broker-b")
}

fn decimal<T: FromStr>(value: &str, segment: &'static str, expected: &'static str) -> Result<T, AddressError> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(segment, expected));
    }
    value.parse().map_err(|_| invalid(segment, expected))
}

fn queue(value: &str) -> Result<QueueRef, AddressError> {
    let shape = || invalid("queue", "queue/<topic>@<broker>:<queue-id>");
    let (name, rest) = value.split_once('@').ok_or_else(shape)?;
    let (node, id) = rest.split_once(':').ok_or_else(shape)?;
    Ok(QueueRef {
        topic: topic(name, "queue topic")?,
        broker_name: broker(node)?,
        queue_id: decimal(id, "queue ID", "a nonnegative 32-bit integer after ':'")?,
    })
}

// Recognize positions only within the first component. An opaque ID can
// contain all three delimiters. A decimal queue or offset disambiguates
// the positional form so a bad number in the other field is diagnosed.
fn message_position(head: &str) -> Option<(&str, &str)> {
    let (position, offset) = head.split_once('#')?;
    let (_, node) = position.split_once('@')?;
    let (_, number) = node.split_once(':')?;
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    (digits(number) || digits(offset)).then_some((position, offset))
}

impl Object {
    fn parse<'a>(kind: &str, tail: &'a str) -> Result<(Self, Option<&'a str>), AddressError> {
        // Multi-component names consume their own separators before the facet.
        let (name, suffix) = split_component(tail);
        let object = match kind {
            "topic" => Self::Topic(topic(name, "topic name")?),
            "group" => {
                validate_subscription_group_name(name)
                    .map_err(|_| invalid("group name", "a valid consumer group such as order-service"))?;
                Self::Group(name.into())
            }
            "queue" => Self::Queue(queue(name)?),
            "msg" => {
                if let Some((position, offset)) = message_position(name) {
                    let message = Message::Position {
                        queue: queue(position)?,
                        offset: decimal(offset, "message offset", "a nonnegative 64-bit integer after '#'")?,
                    };
                    return Ok((Self::Message(message), suffix));
                }
                let (id, facet) = split_identifier(tail)?;
                let id = identifier(id, "message ID", "msg/<id> or msg/<topic>@<broker>:<queue-id>#<offset>")?;
                return Ok((Self::Message(Message::Id(id)), facet));
            }
            "broker" => {
                let (name, id) = match name.split_once(':') {
                    Some((name, id)) => (name, Some(decimal(id, "broker ID", "broker/<name>:<unsigned-id>")?)),
                    None => (name, None),
                };
                Self::Broker {
                    name: broker(name)?,
                    id,
                }
            }
            "client" => {
                let (id, facet) = split_identifier(tail)?;
                return Ok((Self::Client(identifier(id, "client ID", "client/<id>")?), facet));
            }
            "proxy" if is_valid_remoting_endpoint(name) => Self::Proxy(name.into()),
            "proxy" => return Err(invalid("proxy endpoint", "proxy/<host>:<port>")),
            "lite" => {
                let (child, facet) =
                    split_component(suffix.ok_or_else(|| invalid("lite topic", "lite/<parent>/<child>"))?);
                let lite = Self::Lite {
                    parent: topic(name, "lite parent topic")?,
                    child: topic(child, "lite child topic")?,
                };
                return Ok((lite, facet));
            }
            "controller" => Self::Controller(name_segment(name, "controller name", "controller/<name>")?),
            "ns" if name == "config" => Self::NameServer(NameServer::Config),
            "ns" if name == "kv" => {
                let shape = || invalid("nameserver key", "ns/kv/<namespace>/<key>");
                let (namespace, rest) = suffix.and_then(|s| s.split_once('/')).ok_or_else(shape)?;
                let (key, facet) = split_component(rest);
                let kv = NameServer::KeyValue {
                    namespace: identifier(namespace, "namespace", "ns/kv/<namespace>/<key>")?,
                    key: identifier(key, "nameserver key", "ns/kv/<namespace>/<key>")?,
                };
                return Ok((Self::NameServer(kv), facet));
            }
            "ns" if is_valid_remoting_endpoint(name) => Self::NameServer(NameServer::Endpoint(name.into())),
            "ns" => return Err(invalid("nameserver endpoint", "ns/<host>:<port>")),
            "cluster" => Self::Cluster(name_segment(name, "cluster name", "cluster/<name>")?),
            "user" => Self::User(name_segment(name, "user name", "user/<name>")?),
            "acl" => Self::Acl(identifier(name, "ACL subject", "acl/<subject>")?),
            "op" => Self::Operation(name_segment(name, "operation ID", "op/<id>")?),
            _ => return Err(invalid("object kind", Address::SYNTAX)),
        };
        Ok((object, suffix))
    }

    fn facet(&self, suffix: &str) -> Result<Facet, AddressError> {
        use Facet::*;
        let allowed: &'static [Facet] = match self {
            Self::Topic(_) => &[Route, Assignment, Mapping, Order, Lite],
            Self::Group(_) => &[Config, Retry, Dlq, Lite],
            Self::Queue(_) => &[Cq],
            Self::Message(_) => &[Trace],
            Self::Broker { .. } => &[Config, Replicas, Epoch, ColdFlow, ReadAhead, Lite, CqProgress],
            Self::Client(_) => &[Lite, Offsets],
            Self::Controller(_) | Self::NameServer(NameServer::Endpoint(_)) => &[Config],
            Self::Environment
            | Self::Proxy(_)
            | Self::Lite { .. }
            | Self::NameServer(NameServer::Config | NameServer::KeyValue { .. })
            | Self::Cluster(_)
            | Self::User(_)
            | Self::Acl(_)
            | Self::Operation(_) => &[],
        };
        allowed
            .iter()
            .copied()
            .find(|facet| facet.name() == suffix)
            .ok_or(AddressError {
                segment: "facet",
                expected: "the object address alone",
                alternatives: allowed,
            })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Facet {
    Config,
    Retry,
    Dlq,
    Replicas,
    Trace,
    Route,
    Assignment,
    Mapping,
    Order,
    Lite,
    Cq,
    CqProgress,
    Epoch,
    ColdFlow,
    ReadAhead,
    Offsets,
}

impl Facet {
    fn name(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::Retry => "retry",
            Self::Dlq => "dlq",
            Self::Replicas => "replicas",
            Self::Trace => "trace",
            Self::Route => "route",
            Self::Assignment => "assignment",
            Self::Mapping => "mapping",
            Self::Order => "order",
            Self::Lite => "lite",
            Self::Cq => "cq",
            Self::CqProgress => "cq-progress",
            Self::Epoch => "epoch",
            Self::ColdFlow => "cold-flow",
            Self::ReadAhead => "read-ahead",
            Self::Offsets => "offsets",
        }
    }
}

// In an opaque ID only a reserved final path component is a facet. Do not
// re-interpret a known but incompatible facet as part of the target ID.
fn split_identifier(input: &str) -> Result<(&str, Option<&str>), AddressError> {
    use Facet::*;
    const RESERVED: &[Facet] = &[
        Config, Retry, Dlq, Replicas, Trace, Route, Assignment, Mapping, Order, Lite, Cq, CqProgress, Epoch, ColdFlow,
        ReadAhead, Offsets,
    ];
    let reserved = |part: &str| RESERVED.iter().any(|facet| facet.name() == part);
    if let Some((id, suffix)) = input.rsplit_once('/') {
        if input.starts_with('/') || suffix.is_empty() || input.contains("//") {
            return Err(invalid(
                "identifier or facet",
                "a nonempty ID followed by an optional /facet",
            ));
        }
        if id.split('/').skip(1).any(reserved) {
            return Err(invalid("facet", "a single /facet at the end of the address"));
        }
        if reserved(suffix) {
            return Ok((id, Some(suffix)));
        }
    }
    Ok((input, None))
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(env) = &self.env {
            write!(f, "{env}:")?;
        }
        write!(f, "{}", self.object)?;
        if let Some(facet) = self.facet {
            write!(f, "/{}", facet.name())?;
        }
        Ok(())
    }
}

impl fmt::Display for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Environment => Ok(()),
            Self::Topic(name) => write!(f, "topic/{name}"),
            Self::Group(name) => write!(f, "group/{name}"),
            Self::Queue(queue) => {
                f.write_str("queue/")?;
                write_queue(f, queue)
            }
            Self::Message(Message::Id(id)) => write!(f, "msg/{id}"),
            Self::Message(Message::Position { queue, offset }) => {
                f.write_str("msg/")?;
                write_queue(f, queue)?;
                write!(f, "#{offset}")
            }
            Self::Broker { name, id: None } => write!(f, "broker/{name}"),
            Self::Broker { name, id: Some(id) } => write!(f, "broker/{name}:{id}"),
            Self::Client(id) => write!(f, "client/{id}"),
            Self::Proxy(endpoint) => write!(f, "proxy/{endpoint}"),
            Self::Lite { parent, child } => write!(f, "lite/{parent}/{child}"),
            Self::Controller(name) => write!(f, "controller/{name}"),
            Self::NameServer(NameServer::Endpoint(endpoint)) => write!(f, "ns/{endpoint}"),
            Self::NameServer(NameServer::Config) => f.write_str("ns/config"),
            Self::NameServer(NameServer::KeyValue { namespace, key }) => write!(f, "ns/kv/{namespace}/{key}"),
            Self::Cluster(name) => write!(f, "cluster/{name}"),
            Self::User(name) => write!(f, "user/{name}"),
            Self::Acl(subject) => write!(f, "acl/{subject}"),
            Self::Operation(id) => write!(f, "op/{id}"),
        }
    }
}

fn write_queue(f: &mut fmt::Formatter<'_>, queue: &QueueRef) -> fmt::Result {
    write!(f, "{}@{}:{}", queue.topic, queue.broker_name, queue.queue_id)
}
