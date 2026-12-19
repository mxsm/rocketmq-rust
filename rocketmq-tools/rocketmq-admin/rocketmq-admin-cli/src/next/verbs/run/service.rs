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

//! One-shot commands use the same guarded operator services as the TUI.
//! A service request is inert. Its future is only polled inside the exact
//! command, destination and retry policy installed by an OperatorBatch.

mod request;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use rocketmq_admin_core::client_adapter::AdminBuilder;
use rocketmq_admin_core::client_adapter::services::operator::{
    OperatorMode, OperatorScope, OperatorStep, OperatorTarget,
};
use rocketmq_admin_core::client_adapter::services::with_verified_tls;
use rocketmq_admin_core::core::broker::{BrokerQueryAdmin, canonical_remoting_endpoint};
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::core::topic::{TopicUpdateOutcome, TopicUpdateReport};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use uuid::Uuid;

use self::request::Evidence;
use crate::next::ops::{BrokerResult, Outcome, Results};
use crate::next::reads::Error;

// Never derive Debug or Serialize here. In particular, the payload is not
// part of the local record or any diagnostic.
pub(super) enum Call {
    CleanCq {
        topic: Option<String>,
    },
    CleanTopics,
    CleanLog,
    ResetFlushOffset {
        replica_id: u64,
        endpoint: String,
        offset: i64,
    },
    SwitchTimer {
        role: String,
    },
    LiteDispatch {
        topic: String,
        group: String,
        client_id: String,
    },
    Send {
        topic: String,
        body: String,
        keys: Option<String>,
        tags: Option<String>,
        queue: Option<i32>,
    },
    Deliver {
        topic: String,
        message_id: String,
        group: String,
        client_id: String,
    },
    CheckBroker {
        count: u32,
        size: u32,
    },
    CheckTopic {
        topic: String,
        count: u32,
        size: u32,
    },
    CheckCluster {
        count: u32,
        size: u32,
    },
}

impl Call {
    /// Check the exact request the service will receive, without discovery,
    /// credentials, a write client or even a runtime.
    pub(super) fn validate(&self, context: &NamedContext, names: &[String]) -> Result<(), Error> {
        self.prepare(context.request(), names).map(drop)
    }

    fn guard(&self) -> (&'static str, OperatorMode, Option<&str>) {
        use OperatorMode::{Multiple, RoutedSend, Single};
        match self {
            Self::CleanCq { topic } => ("broker.clean_expired_cq", Single, topic.as_deref()),
            Self::CleanTopics => ("broker.clean_unused_topic", Single, None),
            Self::CleanLog => ("broker.delete_expired_commit_log", Single, None),
            Self::ResetFlushOffset { .. } => ("broker.reset_master_flush_offset", Single, None),
            Self::SwitchTimer { .. } => ("broker.switch_timer_engine", Single, None),
            Self::LiteDispatch { topic, .. } => ("lite.trigger_dispatch", Single, Some(topic)),
            Self::Send { topic, .. } => ("producer.send_message", RoutedSend, Some(topic)),
            Self::Deliver { topic, .. } => ("message.direct_consume", Single, Some(topic)),
            Self::CheckBroker { .. } => ("producer.send_message_status", Multiple, None),
            Self::CheckTopic { topic, .. } => ("producer.check_message_send_rt", RoutedSend, Some(topic)),
            Self::CheckCluster { .. } => ("cluster.send_message_rt", Multiple, None),
        }
    }

    fn targets(&self, scope: &OperatorScope, names: &[String]) -> Option<Vec<OperatorTarget>> {
        let first = names.first()?;
        match self {
            Self::ResetFlushOffset { endpoint, .. } => {
                let addr = canonical_remoting_endpoint(endpoint)?;
                return (scope.replica_name(&addr)? == first).then(|| vec![OperatorTarget::Replica(addr)]);
            }
            Self::CleanCq { topic: Some(_) } | Self::LiteDispatch { .. } | Self::Deliver { .. } => {
                scope.queue_counts(first)?;
            }
            Self::Send { queue: Some(id), .. } => {
                let (_, writes) = scope.queue_counts(first)?;
                if u32::try_from(*id).ok()? >= writes {
                    return None;
                }
            }
            Self::Send { queue: None, .. } | Self::CheckTopic { .. } => {
                if scope.route().count() != names.len() || names.iter().any(|n| scope.queue_counts(n).is_none()) {
                    return None;
                }
            }
            Self::CleanCq { topic: None }
            | Self::CleanTopics
            | Self::CleanLog
            | Self::SwitchTimer { .. }
            | Self::CheckBroker { .. }
            | Self::CheckCluster { .. } => {}
        }
        Some(names.iter().cloned().map(OperatorTarget::Master).collect())
    }

    async fn dispatch(
        &self,
        client: Arc<ClientRuntime>,
        context: &NamedContext,
        credentials: Option<AdminCredentials>,
        reader: &mut ReadAdminSession,
        names: &[String],
    ) -> Option<Results> {
        let pins = context.request();
        let request = self.prepare(pins, names).ok()?;
        let (id, mode, topic) = self.guard();
        let mut builder = AdminBuilder::new(client.clone()).timeout_millis(2_000);
        builder = if context.requires_tls() {
            builder.require_verified_tls()
        } else {
            builder.use_tls(false)
        };
        if let Some(signer) = &credentials {
            builder = builder.credentials(signer.clone());
        }
        let discover = || {
            let session = format!("admin-run-{}", Uuid::new_v4().simple());
            builder
                .clone()
                .admin_group(session.clone())
                .instance_name(session)
                .operator_scope(pins, topic, &[])
        };
        let scope = Box::pin(discover()).await?;
        let targets = self.targets(&scope, names)?;
        let batch = scope.batch(id, vec![OperatorStep { targets, mode }])?;
        let current = Box::pin(discover()).await?;
        if let Self::ResetFlushOffset {
            replica_id, endpoint, ..
        } = self
        {
            // OperatorScope binds the replica to a Broker name. Recheck its
            // numeric ID too, since two replicas of a master could swap IDs.
            let inventory = reader.query_health_inventory(pins.cluster()).await.ok()?;
            let name = names.first()?;
            let row = inventory.iter().find(|row| &row.broker_name == name)?;
            if canonical_remoting_endpoint(row.broker_addrs.get(replica_id)?)? != *endpoint
                || canonical_remoting_endpoint(row.broker_addrs.get(&0)?)? != pins.master_address(&row.broker_name)?
            {
                return None;
            }
        }
        let evidence = batch
            .execute(&current, 0, Box::pin(request.invoke(credentials, client)))
            .await;
        Some(results(names, batch.finish(), evidence.as_ref()))
    }
}

pub(super) async fn execute(
    call: &Call,
    client: Arc<ClientRuntime>,
    context: &NamedContext,
    credentials: Option<AdminCredentials>,
    reader: &mut ReadAdminSession,
    names: &[String],
) -> Results {
    let operation = call.dispatch(client, context, credentials, reader, names);
    let report = if context.requires_tls() {
        with_verified_tls(async { Ok(operation.await) }).await.ok().flatten()
    } else {
        operation.await
    };
    // None is possible only before the service future has been polled.
    report.unwrap_or_else(|| names.iter().map(|name| (name.clone(), row(Outcome::Failed))).collect())
}

fn row(outcome: Outcome) -> BrokerResult {
    BrokerResult { outcome, version: None }
}

fn results(names: &[String], report: TopicUpdateReport, evidence: Option<&Evidence>) -> Results {
    let evidence = evidence.filter(|e| match e {
        Evidence::All(_) => true,
        Evidence::Peers(peers) => peers.keys().all(|name| names.contains(name)),
    });
    names
        .iter()
        .map(|name| {
            let mut steps = report.brokers.iter().filter(|r| r.broker == *name);
            // A diagnostic can submit several distinct messages. Core retains
            // both rows for an acknowledged send followed by a rejection.
            let outcome = match (steps.next().map(|r| r.result.outcome), steps.next()) {
                (Some(TopicUpdateOutcome::Applied), None) if evidence.is_some_and(|e| e.confirms(name)) => {
                    Outcome::Verified
                }
                // A diagnostic send can fail locally before the guard sees
                // its packet. Only skip a peer the service did not select.
                (Some(TopicUpdateOutcome::Unchanged), None) => match evidence {
                    Some(Evidence::Peers(peers)) if peers.get(name) == Some(&false) => Outcome::Failed,
                    Some(Evidence::Peers(peers)) if peers.contains_key(name) => Outcome::Unknown,
                    _ => Outcome::Unchanged,
                },
                (Some(TopicUpdateOutcome::Failed | TopicUpdateOutcome::Conflict), None) => Outcome::Failed,
                (Some(TopicUpdateOutcome::Applied | TopicUpdateOutcome::Unknown), None) | (None, _) | (_, Some(_)) => {
                    Outcome::Unknown
                }
            };
            (name.clone(), row(outcome))
        })
        .collect()
}
