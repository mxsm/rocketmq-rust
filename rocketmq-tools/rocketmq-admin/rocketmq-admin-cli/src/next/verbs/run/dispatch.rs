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

//! Resolve the logical target with read-only capabilities. The SDK operation
//! is invoked later under Core's destination guard, after intent publication.

use rocketmq_admin_core::core::broker::{BrokerQueryAdmin, canonical_remoting_endpoint};
use rocketmq_admin_core::core::config_state::ConditionalObject;
use rocketmq_admin_core::core::topic::{GetTopicRouteRequest, TopicQueryAdmin};
use std::collections::BTreeMap;

use super::{
    Job, Run,
    service::{self, Call},
};
use crate::next::Address;
use crate::next::address::{Message, Object};
use crate::next::ops::Outcome;
use crate::next::plan::{
    Digest, Plan,
    operation::{Action, OneOff},
};
use crate::next::reads::Error;
use crate::next::verbs::change::{self, Command, Execution, Inspection, Proposal, ResultSet};

const INVALID: Error = Error::Usage("Invalid one-off operation or target.");
type Route = BTreeMap<String, (u32, u32, u32)>;

async fn route(input: &mut Inspection<'_>, topic: &str) -> Result<Route, Error> {
    ConditionalObject::Topic(topic.into()).validate().map_err(|_| INVALID)?;
    input.scope.charge(1)?;
    let request = GetTopicRouteRequest::try_new(topic).map_err(|_| INVALID)?;
    let info = input
        .reader
        .get_topic_route(&request)
        .await
        .map_err(|_| Error::Unavailable("Could not verify the Topic route."))?
        .ok_or(Error::Missing("The Topic route is missing."))?;
    let mut result = Route::new();
    if info.queues.is_empty() || info.queues.len() != info.brokers.len() {
        return Err(Error::InventoryChanged);
    }
    for q in info.queues {
        if result
            .insert(q.broker_name, (q.read_queue_nums, q.write_queue_nums, q.perm))
            .is_some()
        {
            return Err(Error::InventoryChanged);
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    for broker in info.brokers {
        let endpoint = broker
            .broker_addrs
            .get(&0)
            .and_then(|s| canonical_remoting_endpoint(s))
            .ok_or(Error::InventoryChanged)?;
        if broker.cluster != input.scope.cluster
            || !result.contains_key(&broker.broker_name)
            || input.context.request().master_address(&broker.broker_name) != Some(&endpoint)
            || !seen.insert(broker.broker_name)
        {
            return Err(Error::InventoryChanged);
        }
    }
    Ok(result)
}

async fn replica(input: &mut Inspection<'_>, name: &str, id: u64) -> Result<String, Error> {
    input.scope.charge(1)?;
    let inventory = input
        .reader
        .query_health_inventory(&input.scope.cluster)
        .await
        .map_err(|_| Error::Unavailable("Replica discovery failed."))?;
    let mut rows = inventory.iter().filter(|b| b.broker_name == name);
    let row = rows.next().ok_or(Error::InventoryChanged)?;
    if rows.next().is_some()
        || row
            .broker_addrs
            .get(&0)
            .and_then(|addr| canonical_remoting_endpoint(addr))
            .as_deref()
            != input.context.request().master_address(name)
    {
        return Err(Error::InventoryChanged);
    }
    row.broker_addrs
        .get(&id)
        .and_then(|addr| canonical_remoting_endpoint(addr))
        .ok_or(Error::Missing("The selected replica is absent."))
}

impl Job<'_> {
    // The only construction path to a service call. No default SDK
    // nameserver or unvalidated endpoint is carried by these arguments.
    async fn prepare(&self, input: &mut Inspection<'_>) -> Result<Call, Error> {
        let object = self.address.object();
        Ok(match (self.command, object) {
            (Run::CleanCq { topic, .. }, _) => Call::CleanCq { topic: topic.clone() },
            (Run::CleanTopics(_), _) => Call::CleanTopics,
            (Run::CleanLog(_), _) => Call::CleanLog,
            (Run::ResetFlushOffset { offset, .. }, Object::Broker { name, id: Some(id) }) => Call::ResetFlushOffset {
                replica_id: *id,
                endpoint: replica(input, name, *id).await?,
                offset: *offset,
            },
            (Run::SwitchTimer { role, .. }, _) => Call::SwitchTimer { role: role.clone() },
            (
                Run::LiteDispatch {
                    topic,
                    group,
                    client_id,
                    ..
                },
                _,
            ) => Call::LiteDispatch {
                topic: topic.clone(),
                group: group.clone(),
                client_id: client_id.clone().unwrap_or_default(),
            },
            (
                Run::Send {
                    body,
                    keys,
                    tags,
                    queue,
                    ..
                },
                Object::Topic(topic),
            ) => Call::Send {
                topic: topic.clone(),
                body: body.clone(),
                keys: keys.clone(),
                tags: tags.clone(),
                queue: *queue,
            },
            (
                Run::Deliver {
                    target,
                    message_id,
                    group,
                    client_id,
                    ..
                },
                Object::Topic(topic),
            ) => {
                let message_id = match (message_id, target.address.object()) {
                    (Some(id), _) | (_, Object::Message(Message::Id(id))) => id.clone(),
                    _ => return Err(INVALID),
                };
                Call::Deliver {
                    topic: topic.clone(),
                    message_id,
                    group: group.clone(),
                    client_id: client_id.clone(),
                }
            }
            (Run::SendCheck { count, size, .. }, object) => match object {
                Object::Broker { .. } => Call::CheckBroker {
                    count: *count,
                    size: *size,
                },
                Object::Cluster(name) if *name == input.scope.cluster => Call::CheckCluster {
                    count: *count,
                    size: *size,
                },
                Object::Topic(topic) => Call::CheckTopic {
                    count: *count,
                    size: *size,
                    topic: topic.clone(),
                },
                _ => return Err(INVALID),
            },
            _ => return Err(INVALID),
        })
    }
}

impl Call {
    fn operation(&self) -> Result<(OneOff, &'static str), Error> {
        Ok(match self {
            Self::CleanCq { topic } => (OneOff::CleanCq { topic: topic.clone() }, "cleanExpiredCQ"),
            Self::CleanTopics => (OneOff::CleanTopics, "cleanUnusedTopic"),
            Self::CleanLog => (OneOff::CleanLog, "deleteExpiredCommitLog"),
            Self::SwitchTimer { role } => (
                OneOff::SwitchTimer {
                    role: role.parse().map_err(|_| INVALID)?,
                },
                "switchTimerEngine",
            ),
            Self::ResetFlushOffset { offset, .. } => {
                (OneOff::ResetFlushOffset { offset: *offset }, "resetMasterFlushOffset")
            }
            Self::LiteDispatch {
                topic,
                group,
                client_id,
            } => (
                OneOff::LiteDispatch {
                    all_clients: client_id.is_empty(),
                    topic: topic.clone(),
                    group: group.clone(),
                },
                "triggerLiteDispatch",
            ),
            Self::Deliver { group, .. } => (OneOff::Deliver { group: group.clone() }, "queryMsgByUniqueKey"),
            Self::Send { body, queue, .. } => (
                OneOff::Send {
                    bytes: body.len(),
                    queue: *queue,
                },
                "sendMessage",
            ),
            Self::CheckTopic { count, size, .. } => (
                OneOff::SendCheck {
                    count: *count,
                    size: *size,
                },
                "checkMsgSendRT",
            ),
            Self::CheckBroker { count, size } => (
                OneOff::SendCheck {
                    count: *count,
                    size: *size,
                },
                "sendMsgStatus",
            ),
            Self::CheckCluster { count, size } => (
                OneOff::SendCheck {
                    count: *count,
                    size: *size,
                },
                "clusterRT",
            ),
        })
    }

    fn route_topic(&self) -> Option<&str> {
        match self {
            Self::CleanCq { topic } => topic.as_deref(),
            Self::Send { topic, .. }
            | Self::CheckTopic { topic, .. }
            | Self::LiteDispatch { topic, .. }
            | Self::Deliver { topic, .. } => Some(topic),
            _ => None,
        }
    }

    fn budget(&self, n: usize) -> usize {
        let discovery = if self.route_topic().is_some() { 4 } else { 2 };
        discovery
            + match self {
                Self::CheckCluster { count, .. } => 1 + *count as usize * n,
                Self::CheckBroker { count, .. } => *count as usize + 2,
                Self::CheckTopic { count, .. } => *count as usize + 1,
                Self::Deliver { .. } => 3 + n,
                Self::ResetFlushOffset { .. }
                | Self::Send { .. }
                | Self::LiteDispatch { .. }
                | Self::CleanCq { topic: Some(_) } => 2,
                _ => 1,
            }
    }

    fn binding(&self, route: &Route) -> Result<Digest, Error> {
        // Commit to inputs that must never enter the journal or terminal.
        match self {
            Self::Send { body, keys, tags, .. } => Digest::of(&(route, body, keys, tags)),
            Self::Deliver {
                message_id, client_id, ..
            } => Digest::of(&(route, message_id, client_id)),
            Self::LiteDispatch { client_id, .. } => Digest::of(&(route, client_id)),
            Self::ResetFlushOffset { endpoint, .. } => Digest::of(&(route, endpoint)),
            _ => Digest::of(route),
        }
    }
}

impl Command for Job<'_> {
    type Work = Call;
    const VERB: &'static str = "run";
    fn address(&self) -> &Address {
        &self.address
    }

    async fn inspect(&self, input: &mut Inspection<'_>) -> Result<Proposal<Call>, Error> {
        let call = self.prepare(input).await?;
        let (operation, legacy) = call.operation()?;
        let routes = if let Some(topic) = call.route_topic() {
            route(input, topic).await?
        } else {
            Route::new()
        };
        let names = match (self.command, self.address.object()) {
            (Run::Deliver { .. }, Object::Topic(topic)) => {
                let Call::Deliver { message_id, .. } = &call else {
                    return Err(INVALID);
                };
                // A physical ID embeds its own address. Prove both the
                // registered owner and the stored Topic before allowing a
                // client callback. Keep the ID out of the review and log.
                let selector = Message::Id(message_id.clone());
                let found = crate::next::verbs::get::message::lookup(input.reader, &mut input.scope, &selector)
                    .await?
                    .map_err(|_| Error::Unavailable("Could not verify the stored message."))?;
                if found.metadata.topic != *topic || !routes.contains_key(&found.broker) {
                    return Err(Error::Usage(
                        "The physical message does not belong to this Topic route.",
                    ));
                }
                vec![found.broker]
            }
            (
                Run::Send {
                    broker: Some(name),
                    queue: Some(q),
                    ..
                },
                _,
            ) => {
                if routes
                    .get(name)
                    .is_none_or(|(_, writes, perm)| (*q as u32) >= *writes || perm & 2 == 0)
                {
                    return Err(Error::Usage("Select a writable queue on the registered Broker."));
                }
                vec![name.clone()]
            }
            (_, Object::Broker { name, .. }) => {
                if !routes.is_empty() && !routes.contains_key(name) {
                    return Err(Error::InventoryChanged);
                }
                vec![name.clone()]
            }
            (_, Object::Cluster(_)) => change::select(input.context, &[])?,
            (_, Object::Topic(_)) => routes.keys().cloned().collect(),
            _ => return Err(INVALID),
        };
        call.validate(input.context, &names)?;
        let states = input.read(&names, &ConditionalObject::Broker).await?;
        let legacy = change::unsupported(&states).then_some(legacy);
        let plan = Plan::action(
            input.context,
            &self.address,
            Action::Run { operation },
            Some(call.binding(&routes)?),
            states,
            legacy,
        )?;
        let write_calls = call.budget(input.scope.masters.len());
        Ok(Proposal::new(plan, call, write_calls))
    }

    async fn execute(&self, exec: &mut Execution<'_>, plan: &Plan, call: Call) -> ResultSet {
        let names = plan.review.brokers.keys().cloned().collect::<Vec<_>>();
        let rows = Box::pin(service::execute(
            &call,
            exec.client.clone(),
            exec.context,
            exec.credentials.clone(),
            exec.reader,
            &names,
        ))
        .await;
        let complete = rows
            .values()
            .all(|r| matches!(r.outcome, Outcome::Verified | Outcome::Unchanged))
            && rows.values().any(|r| r.outcome == Outcome::Verified);
        ResultSet {
            rows,
            stopped: (!complete).then_some(
                "The one-off service did not confirm every required step. Check the receipt before retrying.",
            ),
        }
    }
}
