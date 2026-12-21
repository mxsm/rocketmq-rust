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

//! A new pinned observation protects the confirmation interval. The only
//! route to a write session is inside the operation writer's callback.

use std::path::Path;
use std::sync::Arc;

use rocketmq_admin_core::core::config_state::{ConditionalState, ConfigStateQueryAdmin};
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::core::topic::TopicUpdateOutcome;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus, ReadAdminSession};

use super::{Digest, Error, Plan, Request, Set};
use crate::next::ops::writer::Annotation;
use crate::next::ops::{BrokerResult, Outcome, Results, writer::Recorded};
use crate::next::plan::patch::Patch;
use crate::next::query::context_error;

mod session;
use session::Sessions;

/// Only closed, local reasons cross the output boundary. An RPC error
/// may contain credentials, endpoints or arbitrary server text.
enum Stop {
    Preflight,
    Changed,
    OrderMap,
    Drain,
    Conflict,
    Rejected,
    Unverified,
}

impl Stop {
    fn reason(self) -> &'static str {
        match self {
            Self::Preflight => "Cannot verify the pinned master and its current configuration.",
            Self::Changed => "The configuration changed during preflight. Review a fresh plan.",
            Self::OrderMap => "The change requires a separate NameServer order configuration update.",
            Self::Drain => {
                "Cannot confirm that the retiring queues are still drained. Check traffic and preview again."
            }
            Self::Conflict => "Conditional write refused because the state changed.",
            Self::Rejected => "The Broker change was rejected or not sent.",
            Self::Unverified => "Write, persistence or read-back could not be verified.",
        }
    }
}

pub(in crate::next::verbs) struct Execution {
    pub(super) brokers: Results,
    pub(super) stopped: Option<&'static str>,
}

pub(super) async fn run(
    client: Arc<ClientRuntime>,
    context: &NamedContext,
    request: &Request,
    options: &Set,
    file: &Path,
    approved: &Digest,
    expected: &str,
) -> Result<Recorded<Execution>, Error> {
    let (mut reader, credentials) = Box::pin(context.open(client.clone())).await.map_err(context_error)?;
    let result = async {
        let plan = Plan::refresh(&mut reader, context, request, options.max_calls).await?;
        plan.require_executable()?;
        plan.verify(approved, expected)?;
        Write {
            client,
            context,
            request,
            credentials,
            file,
            annotation: &options.annotation,
        }
        .execute(&mut reader, &plan, async |_, _| true)
        .await
    }
    .await;
    Box::pin(reader.shutdown()).await;
    result
}

/// Shared conditional execution for set and undo. The extra read guard runs
/// after preflight and just before each seal is consumed.
pub(in crate::next::verbs) struct Write<'a> {
    pub(in crate::next::verbs) client: Arc<ClientRuntime>,
    pub(in crate::next::verbs) context: &'a NamedContext,
    pub(in crate::next::verbs) request: &'a Request,
    pub(in crate::next::verbs) credentials: Option<AdminCredentials>,
    pub(in crate::next::verbs) file: &'a Path,
    pub(in crate::next::verbs) annotation: &'a Annotation,
}

impl Write<'_> {
    pub(in crate::next::verbs) async fn execute(
        self,
        reader: &mut ReadAdminSession,
        plan: &Plan,
        mut guard: impl AsyncFnMut(&mut ReadAdminSession, &str) -> bool,
    ) -> Result<Recorded<Execution>, Error> {
        let groups = plan.groups()?;
        let lane = self.client.service_context().storage_io();
        let client = self.client.clone();
        self.annotation
            .record(lane, self.file, plan, |_| async move {
                let sessions = Sessions::new(client, self.context, &self.request.object, self.credentials);
                let mut result = Execution::pending(&groups);
                for (patch, names) in groups {
                    if let Err(reason) = result.group(&sessions, reader, &patch, names, &mut guard).await {
                        result.stopped = Some(reason.reason());
                        break;
                    }
                }
                (result.brokers.clone(), result)
            })
            .await
            .map_err(Error::from)
    }
}

impl Execution {
    fn pending(groups: &[(Patch, Vec<&str>)]) -> Self {
        let brokers = groups
            .iter()
            .flat_map(|(_, names)| names.iter())
            .map(|name| {
                (
                    (*name).to_owned(),
                    BrokerResult {
                        outcome: Outcome::NotAttempted,
                        version: None,
                    },
                )
            })
            .collect();
        Self { brokers, stopped: None }
    }

    /// Prepare the entire equal-base group before sending any writes for it.
    /// Each seal authorizes just one named master. Consume every seal exactly
    /// once, including when an earlier preflight, write or verification failed.
    async fn group(
        &mut self,
        sessions: &Sessions<'_>,
        reader: &mut ReadAdminSession,
        patch: &Patch,
        names: Vec<&str>,
        guard: &mut impl AsyncFnMut(&mut ReadAdminSession, &str) -> bool,
    ) -> Result<(), Stop> {
        let mut prepared = Vec::with_capacity(names.len());
        let mut status = Ok(());
        for name in names {
            match sessions.preflight(name, patch).await {
                Ok(seal) => prepared.push((name, seal)),
                Err(reason) => {
                    self.brokers.insert(
                        name.to_owned(),
                        BrokerResult {
                            outcome: Outcome::Failed,
                            version: None,
                        },
                    );
                    status = Err(reason);
                    break;
                }
            }
        }
        for (name, seal) in prepared {
            if status.is_err() {
                seal.close().await;
                continue;
            }
            if !guard(reader, name).await {
                seal.close().await;
                status = Err(Stop::Drain);
                continue;
            }
            let outcome = seal.commit(name).await;
            let state = read_back(reader, sessions, name).await;
            let result = classify(patch, outcome, state.as_ref());
            self.brokers.insert(name.to_owned(), result);
            status = match result.outcome {
                Outcome::Verified | Outcome::Unchanged => Ok(()),
                Outcome::Failed if outcome == TopicUpdateOutcome::Conflict => Err(Stop::Conflict),
                Outcome::Failed => Err(Stop::Rejected),
                Outcome::Unknown | Outcome::NotAttempted => Err(Stop::Unverified),
            };
        }
        status
    }
}

async fn read_back(reader: &mut ReadAdminSession, sessions: &Sessions<'_>, name: &str) -> Option<ConditionalState> {
    let pins = sessions.context.request();
    if !matches!(reader.check_context_identity(pins).await, Ok(DoctorStatus::Passed)) {
        return None;
    }
    let address = pins.master_address(name)?;
    reader.query_conditional_state_at(address, sessions.object).await.ok()
}

fn classify(patch: &Patch, ack: TopicUpdateOutcome, state: Option<&ConditionalState>) -> BrokerResult {
    let version = match state {
        Some(ConditionalState::Topic { version, .. } | ConditionalState::Group { version, .. }) => Some(*version),
        Some(ConditionalState::Broker(config)) => Some(config.generation),
        _ => None,
    };
    let matches = state.is_some_and(|actual| patch.matches_after(actual));
    // Never promote a lost reply, failed persistence or concurrent writer
    // to a verified change merely because a later read found the target.
    let outcome = match ack {
        TopicUpdateOutcome::Applied if matches => Outcome::Verified,
        TopicUpdateOutcome::Unchanged if matches => Outcome::Unchanged,
        TopicUpdateOutcome::Conflict => Outcome::Failed,
        TopicUpdateOutcome::Failed if state.is_some_and(|actual| patch.matches_before(actual)) => Outcome::Failed,
        TopicUpdateOutcome::Unknown
        | TopicUpdateOutcome::Failed
        | TopicUpdateOutcome::Applied
        | TopicUpdateOutcome::Unchanged => Outcome::Unknown,
    };
    BrokerResult { outcome, version }
}
