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

//! Each Core review owns its preflight session. Keep the logical master,
//! pinned endpoint and full typed base together until commit or close.

use std::future::pending;
use std::sync::Arc;

use rocketmq_admin_core::core::config_state::ConditionalObject;
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::core::topic::TopicUpdateOutcome;
use rocketmq_admin_core::mutation_client_adapter::{
    ChangeDiff, MutationAdminBuilder, ReviewChange, ReviewTarget, ReviewedChange, ReviewedTopic,
};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use uuid::Uuid;

use super::{Patch, Stop};

pub(super) struct Sessions<'a> {
    pub(super) context: &'a NamedContext,
    pub(super) object: &'a ConditionalObject,
    builder: MutationAdminBuilder,
}

pub(super) enum Seal {
    Topic(ReviewedTopic),
    Change(ReviewedChange),
}

impl<'a> Sessions<'a> {
    pub(super) fn new(
        client: Arc<ClientRuntime>,
        context: &'a NamedContext,
        object: &'a ConditionalObject,
        credentials: Option<AdminCredentials>,
    ) -> Self {
        let builder = MutationAdminBuilder::new(client)
            .namesrv_addr(context.request().nameserver())
            .vip_channel_enabled(false)
            .timeout_millis(2_000);
        let mut builder = if context.requires_tls() {
            builder.require_verified_tls()
        } else {
            builder.use_tls(false)
        };
        if let Some(credentials) = credentials {
            builder = builder.credentials(credentials);
        }
        Self {
            context,
            object,
            builder,
        }
    }

    pub(super) async fn preflight(&self, name: &str, patch: &Patch) -> Result<Seal, Stop> {
        let id = Uuid::new_v4().simple();
        let builder = self
            .builder
            .clone()
            .admin_group(format!("admin-set-{id}"))
            .instance_name(format!("admin-set-{id}"));
        let pins = self.context.request();
        let change = match (self.object, patch) {
            (ConditionalObject::Topic(topic), Patch::Topic { current, patch }) => {
                let review = Box::pin(builder.review_topic(pins, Some(name), topic, *patch, current, pending()))
                    .await
                    .map_err(|_| Stop::Preflight)?;
                // set never creates an absent Topic or rewrites a cluster-wide
                // NameServer map outside the reviewed conditional Broker fields.
                let refusal = match review.targets() {
                    [row] if row.broker_name == name && row.current.as_ref() == Some(current) => row
                        .order
                        .as_ref()
                        .filter(|order| order.before != order.desired)
                        .map(|_| Stop::OrderMap),
                    _ => Some(Stop::Changed),
                };
                if let Some(reason) = refusal {
                    Box::pin(review.close()).await;
                    return Err(reason);
                }
                return Ok(Seal::Topic(review));
            }
            (ConditionalObject::Group(group), Patch::Group { desired, .. }) => ReviewChange::Group {
                group: group.clone(),
                replacement: desired.clone(),
            },
            (ConditionalObject::RequestMode { topic, group }, Patch::Mode { desired, .. }) => ReviewChange::Mode {
                group: group.clone(),
                topic: topic.clone(),
                replacement: *desired,
            },
            (ConditionalObject::Broker, Patch::Broker { patch, .. }) => ReviewChange::Config(*patch),
            _ => return Err(Stop::Preflight),
        };
        let target = ReviewTarget::Broker(name.to_owned());
        let review = Box::pin(builder.review_change(Some(pins), target, change, pending()))
            .await
            .map_err(|_| Stop::Preflight)?;
        let approved = match (review.targets(), patch) {
            ([ChangeDiff::Group { broker, current, .. }], Patch::Group { current: base, .. }) => {
                broker == name && current.as_ref() == Some(base)
            }
            ([ChangeDiff::Mode { broker, current, .. }], Patch::Mode { current: base, .. }) => {
                broker == name && current == base
            }
            ([ChangeDiff::Config { broker, current, .. }], Patch::Broker { current: base, .. }) => {
                broker == name && current == base
            }
            _ => false,
        };
        if !approved {
            Box::pin(review.close()).await;
            return Err(Stop::Changed);
        }
        Ok(Seal::Change(review))
    }
}

impl Seal {
    pub(super) async fn close(self) {
        match self {
            Self::Topic(review) => Box::pin(review.close()).await,
            Self::Change(review) => Box::pin(review.close()).await,
        }
    }

    pub(super) async fn commit(self, name: &str) -> TopicUpdateOutcome {
        let report = match self {
            Self::Topic(review) => Box::pin(review.commit()).await.0,
            Self::Change(review) => Box::pin(review.commit()).await.0,
        };
        match report.brokers.as_slice() {
            [row] if row.broker == name => {
                if report
                    .order
                    .is_some_and(|step| step.outcome != TopicUpdateOutcome::Unchanged)
                {
                    return match row.result.outcome {
                        TopicUpdateOutcome::Applied | TopicUpdateOutcome::Unknown => TopicUpdateOutcome::Unknown,
                        TopicUpdateOutcome::Unchanged | TopicUpdateOutcome::Failed => TopicUpdateOutcome::Failed,
                        TopicUpdateOutcome::Conflict => TopicUpdateOutcome::Conflict,
                    };
                }
                row.result.outcome
            }
            _ => TopicUpdateOutcome::Unknown,
        }
    }
}
