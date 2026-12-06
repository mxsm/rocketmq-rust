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

#![cfg(feature = "write-tools")]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_admin_core::core::supervised_mutation as admin;
use rocketmq_runtime::TaskGroup;
use serde::Serialize;
use tokio::sync::oneshot;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::audit::AuditBrokerSet;
use crate::audit::AuditContext;
use crate::audit::AuditInvocationId;
use crate::audit::AuditResult;
use crate::audit::AuditSubject;
use crate::audit::AuditTarget;
use crate::audit::AuditTargetResults;
use crate::audit::AuditTrail;
use crate::audit::MutationAuditEvidence;
use crate::error::ControlError;
use crate::guard::AuthorizedMutation;
use crate::model::ClusterName;
use crate::model::ControlOperation;
use crate::model::Principal;
use crate::telemetry::AuditStage;
use crate::telemetry::ControlSignals;
use crate::telemetry::MutationRecord;
use crate::tools;

const IDEMPOTENCY_TTL: Duration = Duration::from_secs(10 * 60);
const IDEMPOTENCY_CAPACITY: usize = 4096;
const SESSION_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) type RuntimeFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone)]
pub(crate) enum MutationToolRequest {
    Topic(tools::UpsertTopicArgs),
    ConsumerGroup(tools::UpsertConsumerGroupArgs),
    ConsumerOffset(tools::ResetConsumerOffsetArgs),
    BrokerConfig(tools::PatchBrokerConfigArgs),
    ConsumerRequestMode(tools::SetConsumerRequestModeArgs),
    ProxyDrainBegin(tools::ProxyDrainArgs),
    ProxyDrainCancel(tools::ProxyDrainArgs),
    BrokerLogFilterSet(tools::SetBrokerLogFilterTtlArgs),
    BrokerLogFilterRestore(tools::RestoreBrokerLogFilterArgs),
}

impl MutationToolRequest {
    fn operation(&self) -> ControlOperation {
        match self {
            Self::Topic(_) => ControlOperation::TopicUpsert,
            Self::ConsumerGroup(_) => ControlOperation::ConsumerGroupUpsert,
            Self::ConsumerOffset(_) => ControlOperation::ConsumerOffsetReset,
            Self::BrokerConfig(_) => ControlOperation::BrokerConfigPatch,
            Self::ConsumerRequestMode(_) => ControlOperation::ConsumerRequestMode,
            Self::ProxyDrainBegin(_) => ControlOperation::ProxyDrainBegin,
            Self::ProxyDrainCancel(_) => ControlOperation::ProxyDrainCancel,
            Self::BrokerLogFilterSet(_) => ControlOperation::BrokerLogFilterSet,
            Self::BrokerLogFilterRestore(_) => ControlOperation::BrokerLogFilterRestore,
        }
    }

    pub(crate) fn dry_run(&self) -> bool {
        match self {
            Self::Topic(args) => args.dry_run,
            Self::ConsumerGroup(args) => args.dry_run,
            Self::ConsumerOffset(args) => args.dry_run,
            Self::BrokerConfig(args) => args.dry_run,
            Self::ConsumerRequestMode(args) => args.dry_run,
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => args.dry_run,
            Self::BrokerLogFilterSet(args) => args.dry_run,
            Self::BrokerLogFilterRestore(args) => args.dry_run,
        }
    }

    fn request_key(&self) -> Option<&str> {
        match self {
            Self::Topic(args) => args.request_key.as_deref(),
            Self::ConsumerGroup(args) => args.request_key.as_deref(),
            Self::ConsumerOffset(args) => args.request_key.as_deref(),
            Self::BrokerConfig(args) => args.request_key.as_deref(),
            Self::ConsumerRequestMode(args) => args.request_key.as_deref(),
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => args.request_key.as_deref(),
            Self::BrokerLogFilterSet(args) => args.request_key.as_deref(),
            Self::BrokerLogFilterRestore(args) => args.request_key.as_deref(),
        }
    }

    fn reason(&self) -> Option<&str> {
        match self {
            Self::Topic(args) => args.reason.as_deref(),
            Self::ConsumerGroup(args) => args.reason.as_deref(),
            Self::ConsumerOffset(args) => args.reason.as_deref(),
            Self::BrokerConfig(args) => args.reason.as_deref(),
            Self::ConsumerRequestMode(args) => args.reason.as_deref(),
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => args.reason.as_deref(),
            Self::BrokerLogFilterSet(args) => args.reason.as_deref(),
            Self::BrokerLogFilterRestore(args) => args.reason.as_deref(),
        }
    }

    /// The plan that an execution expects to find, when the caller named one.
    pub(crate) fn expected_plan_digest(&self) -> Option<&str> {
        match self {
            Self::Topic(args) => args.expected_plan_digest.as_deref(),
            Self::ConsumerGroup(args) => args.expected_plan_digest.as_deref(),
            Self::ConsumerOffset(args) => args.expected_plan_digest.as_deref(),
            Self::BrokerConfig(args) => args.expected_plan_digest.as_deref(),
            Self::ConsumerRequestMode(args) => args.expected_plan_digest.as_deref(),
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => args.expected_plan_digest.as_deref(),
            Self::BrokerLogFilterSet(args) => args.expected_plan_digest.as_deref(),
            Self::BrokerLogFilterRestore(args) => args.expected_plan_digest.as_deref(),
        }
    }

    fn target_names(&self) -> Vec<String> {
        match self {
            Self::Topic(args) => args.broker_names.clone(),
            Self::ConsumerGroup(args) => args.broker_names.clone(),
            Self::ConsumerOffset(args) => vec![args.topic.clone(), args.consumer_group.clone()],
            Self::BrokerConfig(args) => vec![args.broker_name.clone()],
            Self::ConsumerRequestMode(args) => vec![args.topic.clone(), args.consumer_group.clone()],
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => vec![args.proxy_name.clone()],
            Self::BrokerLogFilterSet(args) => vec![args.broker_name.clone()],
            Self::BrokerLogFilterRestore(args) => vec![args.broker_name.clone()],
        }
    }

    fn canonical_payload(&self) -> Result<String, ControlError> {
        let mut canonical = self.clone();
        match &mut canonical {
            Self::Topic(args) => args.broker_names.sort(),
            Self::ConsumerGroup(args) => args.broker_names.sort(),
            Self::ConsumerOffset(_)
            | Self::BrokerConfig(_)
            | Self::ConsumerRequestMode(_)
            | Self::ProxyDrainBegin(_)
            | Self::ProxyDrainCancel(_)
            | Self::BrokerLogFilterSet(_)
            | Self::BrokerLogFilterRestore(_) => {}
        }
        serde_json::to_string(&canonical).map_err(|_| ControlError::invalid_argument())
    }

    /// Describes the object of this call for its audit records.
    ///
    /// Nothing here needs an RPC, so the `started` record can carry it before any session opens.
    fn audit_subject(&self) -> Result<AuditSubject, ControlError> {
        let name = |name: &String| Some(name.clone());
        let target = match self {
            Self::Topic(args) => AuditTarget {
                topic: name(&args.topic),
                brokers: Some(AuditBrokerSet::from_names(&args.broker_names)),
                ..AuditTarget::default()
            },
            Self::ConsumerGroup(args) => AuditTarget {
                consumer_group: name(&args.consumer_group),
                brokers: Some(AuditBrokerSet::from_names(&args.broker_names)),
                ..AuditTarget::default()
            },
            Self::ConsumerOffset(args) => AuditTarget {
                topic: name(&args.topic),
                consumer_group: name(&args.consumer_group),
                ..AuditTarget::default()
            },
            Self::BrokerConfig(args) => AuditTarget {
                broker: name(&args.broker_name),
                ..AuditTarget::default()
            },
            Self::ConsumerRequestMode(args) => AuditTarget {
                topic: name(&args.topic),
                consumer_group: name(&args.consumer_group),
                ..AuditTarget::default()
            },
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => AuditTarget {
                proxy: name(&args.proxy_name),
                ..AuditTarget::default()
            },
            Self::BrokerLogFilterSet(args) => AuditTarget {
                broker: name(&args.broker_name),
                ..AuditTarget::default()
            },
            Self::BrokerLogFilterRestore(args) => AuditTarget {
                broker: name(&args.broker_name),
                ..AuditTarget::default()
            },
        };
        AuditSubject::try_new(
            self.operation(),
            target,
            self.requested_digest()?,
            self.request_key().map(|key| crate::audit::sha256_hex(key.as_bytes())),
        )
    }

    /// Digests what this call asks for: its arguments with the Broker names sorted and without
    /// `reason`, `request_key`, `dry_run`, `confirm` and `expected_plan_digest`, which say how and
    /// why, not what. The identifier of a drain or of a log filter is part of what is asked, so it
    /// is digested and never recorded. A dry run and the execution of its plan therefore ask for
    /// the same thing.
    fn requested_digest(&self) -> Result<String, ControlError> {
        let mut canonical = self.clone();
        match &mut canonical {
            Self::Topic(args) => args.broker_names.sort(),
            Self::ConsumerGroup(args) => args.broker_names.sort(),
            Self::ConsumerOffset(_)
            | Self::BrokerConfig(_)
            | Self::ConsumerRequestMode(_)
            | Self::ProxyDrainBegin(_)
            | Self::ProxyDrainCancel(_)
            | Self::BrokerLogFilterSet(_)
            | Self::BrokerLogFilterRestore(_) => {}
        }
        let mut requested = serde_json::to_value(&canonical).map_err(|_| ControlError::invalid_argument())?;
        if let Some(arguments) = requested.as_object_mut() {
            for excluded in [
                "reason",
                "request_key",
                "dry_run",
                "confirm",
                tools::EXPECTED_PLAN_DIGEST_ARGUMENT,
            ] {
                arguments.remove(excluded);
            }
        }
        Ok(crate::audit::digest_canonical_json(&requested))
    }
}

impl Serialize for MutationToolRequest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Topic(args) => args.serialize(serializer),
            Self::ConsumerGroup(args) => args.serialize(serializer),
            Self::ConsumerOffset(args) => args.serialize(serializer),
            Self::BrokerConfig(args) => args.serialize(serializer),
            Self::ConsumerRequestMode(args) => args.serialize(serializer),
            Self::ProxyDrainBegin(args) | Self::ProxyDrainCancel(args) => args.serialize(serializer),
            Self::BrokerLogFilterSet(args) => args.serialize(serializer),
            Self::BrokerLogFilterRestore(args) => args.serialize(serializer),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub(crate) enum MutationToolResponse {
    Topic(tools::TopicMutationToolResponse),
    ConsumerGroup(tools::ConsumerGroupMutationToolResponse),
    ConsumerOffset(tools::OffsetMutationToolResponse),
    BrokerConfig(tools::BrokerConfigMutationToolResponse),
    ConsumerRequestMode(tools::RequestModeMutationToolResponse),
    ProxyDrain(tools::ProxyDrainToolResponse),
    BrokerLogFilter(tools::BrokerLogFilterToolResponse),
}

impl MutationToolResponse {
    pub(crate) fn is_error(&self) -> bool {
        match self {
            Self::Topic(response) => response.is_error(),
            Self::ConsumerGroup(response) => response.is_error(),
            Self::ConsumerOffset(response) => response.is_error(),
            Self::BrokerConfig(response) => response.is_error(),
            Self::ConsumerRequestMode(response) => response.is_error(),
            Self::ProxyDrain(response) => response.is_error(),
            Self::BrokerLogFilter(response) => response.is_error(),
        }
    }

    fn audit_terminal(&self) -> (AuditResult, Option<crate::error::ControlErrorCode>) {
        let (status, error_code) = match self {
            Self::Topic(response) => (response.status, response.error_code),
            Self::ConsumerGroup(response) => (response.status, response.error_code),
            Self::ConsumerOffset(response) => (response.status, response.error_code),
            Self::BrokerConfig(response) => (response.status, response.error_code),
            Self::ConsumerRequestMode(response) => (response.status, response.error_code),
            Self::ProxyDrain(response) => (response.status, response.error_code),
            Self::BrokerLogFilter(response) => (response.status, response.error_code),
        };
        match status {
            tools::MutationStatus::Planned => (AuditResult::Planned, error_code),
            tools::MutationStatus::Applied => (AuditResult::Applied, error_code),
            tools::MutationStatus::Partial => (AuditResult::Partial, error_code),
            tools::MutationStatus::Conflict => (AuditResult::Conflict, error_code),
            tools::MutationStatus::Failed => (AuditResult::Failed, error_code),
        }
    }
}

/// The response of one mutation call and the invocation its durable audit pair records.
///
/// The invocation belongs to the call, not to the response: a response replayed from the
/// request-key cache is returned under the invocation of the call that asked for it.
#[derive(Debug, Clone)]
pub(crate) struct InvokedMutation {
    pub(crate) invocation_id: AuditInvocationId,
    pub(crate) response: MutationToolResponse,
    /// The digest of the plan that `response` reports, when the call was a dry run.
    pub(crate) plan_digest: Option<String>,
}

pub(crate) trait MutationToolSession: Send {
    fn run<'a>(
        &'a mut self,
        request: MutationToolRequest,
    ) -> RuntimeFuture<'a, Result<MutationToolResponse, ControlError>>;
    fn shutdown(&mut self) -> RuntimeFuture<'_, Result<(), ControlError>>;
}

pub(crate) trait MutationToolSessionFactory: Send + Sync {
    fn open<'a>(
        &'a self,
        cluster: &'a ClusterName,
    ) -> RuntimeFuture<'a, Result<Box<dyn MutationToolSession>, ControlError>>;
}

#[derive(Clone)]
pub(crate) struct ToolRuntime {
    audit: AuditTrail,
    factory: Arc<dyn MutationToolSessionFactory>,
    operation_timeout: Duration,
    owner: TaskGroup,
    idempotency: Arc<Mutex<IdempotencyState>>,
    admission: Arc<Admission>,
    signals: ControlSignals,
}

impl ToolRuntime {
    pub(crate) fn new(
        audit: AuditTrail,
        factory: Arc<dyn MutationToolSessionFactory>,
        operation_timeout: Duration,
        owner: TaskGroup,
    ) -> Self {
        Self {
            audit,
            factory,
            operation_timeout,
            owner,
            idempotency: Arc::new(Mutex::new(IdempotencyState::default())),
            admission: Admission::new(crate::config::LimitsConfig::default()),
            signals: ControlSignals::default(),
        }
    }

    pub(crate) fn with_signals(mut self, signals: ControlSignals) -> Self {
        self.signals = signals;
        self
    }

    /// Replaces the default call budgets with the configured ones.
    pub(crate) fn with_limits(mut self, limits: crate::config::LimitsConfig) -> Self {
        self.admission = Admission::new(limits);
        self
    }

    #[cfg(test)]
    pub(crate) async fn execute(
        &self,
        principal: &Principal,
        authorized: &AuthorizedMutation,
        request: MutationToolRequest,
        cancellation: CancellationToken,
    ) -> Result<MutationToolResponse, ControlError> {
        self.execute_invoked(principal, authorized, request, cancellation)
            .await
            .map(|invoked| invoked.response)
    }

    /// Runs one authorized mutation call and returns its response with its invocation.
    ///
    /// # Errors
    ///
    /// Returns the closed error of a call that was refused, could not be audited, or ended
    /// without a response. Such a call can still be found by its request key.
    pub(crate) async fn execute_invoked(
        &self,
        principal: &Principal,
        authorized: &AuthorizedMutation,
        request: MutationToolRequest,
        cancellation: CancellationToken,
    ) -> Result<InvokedMutation, ControlError> {
        let started = tokio::time::Instant::now();
        let rejected = |error: &ControlError| {
            self.signals.call_rejected(
                crate::telemetry::tool_name(authorized.operation()),
                error.code(),
                started.elapsed(),
            );
        };
        // A dry run answers with the digest of its plan, which covers what the request asks for.
        let planned_request = request
            .dry_run()
            .then(|| request.requested_digest())
            .transpose()
            .inspect_err(&rejected)?;
        let (invocation_id, receiver) = self
            .start_supervised(principal, authorized, request, cancellation, started)
            .await
            .inspect_err(&rejected)?;
        let response = receiver.await.map_err(|_| {
            self.signals.audit_failed(AuditStage::Supervisor);
            ControlError::audit_unavailable()
        })??;
        let plan_digest = planned_request
            .map(|requested_digest| plan_binding::plan_digest(&requested_digest, &response))
            .transpose()?;
        Ok(InvokedMutation {
            invocation_id,
            response,
            plan_digest,
        })
    }

    /// Persists the `started` record and hands the mutation to its supervisor.
    ///
    /// The supervisor records the terminal state itself, so the mutation is logged even when the
    /// request that started it is dropped. An error returned here means no supervisor ran.
    async fn start_supervised(
        &self,
        principal: &Principal,
        authorized: &AuthorizedMutation,
        request: MutationToolRequest,
        cancellation: CancellationToken,
        started: tokio::time::Instant,
    ) -> Result<
        (
            AuditInvocationId,
            oneshot::Receiver<Result<MutationToolResponse, ControlError>>,
        ),
        ControlError,
    > {
        // Admission comes first: a refused call must not cost an audit record or a cache slot.
        let permit = match self.admission.admit(&principal.subject, request.dry_run()) {
            Ok(permit) => permit,
            Err(error) => {
                self.signals.rate_limit_decided(false);
                return Err(error);
            }
        };
        self.signals.rate_limit_decided(true);
        let audit_context = AuditContext::try_new(authorized.operator(), request.reason())?;
        let subject = request.audit_subject()?;
        let cluster = authorized.cluster().clone();
        let identity = IdempotencyIdentity::from_request(principal, &cluster, &request)?;
        let admission =
            match idempotency::admit_cache(&self.idempotency, identity.key.as_ref(), &identity.payload).await {
                Ok(admission) => admission,
                Err(idempotency::AdmissionError::Capacity) => return Err(ControlError::operation_unavailable()),
                Err(idempotency::AdmissionError::Collision) => {
                    let invocation = self
                        .audit
                        .start(
                            &audit_context,
                            authorized.operation(),
                            authorized.cluster(),
                            request.dry_run(),
                            &subject,
                        )
                        .await
                        .inspect_err(|_| self.signals.audit_failed(AuditStage::Started))?;
                    let error = ControlError::invalid_argument();
                    self.audit
                        .terminal(
                            &invocation,
                            AuditResult::Failed,
                            Some(error.code()),
                            &MutationAuditEvidence::default(),
                        )
                        .await
                        .inspect_err(|_| self.signals.audit_failed(AuditStage::Terminal))?;
                    return Err(error);
                }
            };
        self.signals.cache_event(admission.event());
        let is_leader = matches!(&admission, idempotency::CacheAdmission::Leader);
        let invocation = match self
            .audit
            .start(
                &audit_context,
                authorized.operation(),
                authorized.cluster(),
                request.dry_run(),
                &subject,
            )
            .await
        {
            Ok(invocation) => invocation,
            Err(error) => {
                self.signals.audit_failed(AuditStage::Started);
                if is_leader {
                    idempotency::abort_cache_reservation(&self.idempotency, &identity, error.clone()).await;
                }
                return Err(error);
            }
        };
        let (sender, receiver) = oneshot::channel();
        let audit = self.audit.clone();
        let factory = self.factory.clone();
        let operation_timeout = self.operation_timeout;
        let owner_cancellation = self.owner.cancellation_token();
        let cache = self.idempotency.clone();
        let cleanup_identity = identity.clone();
        let task_invocation = invocation.clone();
        let signals = self.signals.clone();
        let operation = authorized.operation();
        let dry_run = request.dry_run();
        let record_cluster = cluster.clone();
        let spawn = self.owner.spawn_service("mcp-control-mutation-supervisor", async move {
            // The concurrent slot is held until the terminal record is written.
            let _permit = permit;
            let result = execute_admitted(
                cache,
                identity,
                admission,
                factory,
                cluster,
                request,
                operation_timeout,
                cancellation,
                owner_cancellation,
            )
            .await;
            let (audit_result, error_code) = terminal_audit(&result);
            let terminal = audit
                .terminal(
                    &task_invocation,
                    audit_result,
                    error_code,
                    &extract_mutation_audit_evidence(&result),
                )
                .await;
            if terminal.is_err() {
                signals.audit_failed(AuditStage::Terminal);
            }
            signals.mutation_finished(MutationRecord {
                operation,
                cluster: &record_cluster,
                dry_run,
                result: audit_result,
                error_code,
                invocation: task_invocation.id(),
                audit_recorded: terminal.is_ok(),
                elapsed: started.elapsed(),
            });
            let delivered = terminal.map_or_else(Err, |_| result);
            let _ = sender.send(delivered);
        });
        if spawn.is_err() {
            let error = ControlError::execution_failed();
            if is_leader {
                idempotency::abort_cache_reservation(&self.idempotency, &cleanup_identity, error.clone()).await;
            }
            self.audit
                .terminal(
                    &invocation,
                    AuditResult::Failed,
                    Some(error.code()),
                    &MutationAuditEvidence::default(),
                )
                .await
                .inspect_err(|_| self.signals.audit_failed(AuditStage::Terminal))?;
            return Err(error);
        }
        Ok((invocation.id(), receiver))
    }
}

/// Maps a finished attempt to the result and error code of its terminal audit record.
fn terminal_audit(
    result: &Result<MutationToolResponse, ControlError>,
) -> (AuditResult, Option<crate::error::ControlErrorCode>) {
    match result {
        Ok(response) => response.audit_terminal(),
        Err(error) if error.code() == crate::error::ControlErrorCode::PreconditionConflict => {
            (AuditResult::Conflict, Some(error.code()))
        }
        Err(error) if error.code() == crate::error::ControlErrorCode::PartialApply => {
            (AuditResult::Partial, Some(error.code()))
        }
        Err(error) => (AuditResult::Failed, Some(error.code())),
    }
}

/// Whether a finished attempt settled what happened to its targets.
///
/// Applied, partially applied and conflicting attempts did: a repeated request key replays them.
/// A failed attempt did not. It may have timed out, been cancelled or lost its verification read,
/// so the same key must read the cluster again instead of repeating the error.
fn is_settled(result: &Result<MutationToolResponse, ControlError>) -> bool {
    matches!(
        terminal_audit(result).0,
        AuditResult::Applied | AuditResult::Partial | AuditResult::Conflict
    )
}

/// Reads what a finished attempt reported about its targets, for the terminal audit record.
///
/// An attempt without a result reports nothing: after a timeout or an adapter error the record
/// does not claim to know whether a write happened.
fn extract_mutation_audit_evidence(result: &Result<MutationToolResponse, ControlError>) -> MutationAuditEvidence {
    let Ok(Ok(response)) = result.as_ref().map(serde_json::to_value) else {
        return MutationAuditEvidence::default();
    };
    let read = |value: &serde_json::Value| match value {
        serde_json::Value::Null => false,
        serde_json::Value::Object(members) => !members.is_empty(),
        serde_json::Value::Array(items) => !items.is_empty(),
        _ => true,
    };
    let targets = response.get("targets").and_then(serde_json::Value::as_array);
    MutationAuditEvidence {
        before_digest: response
            .get("before")
            .filter(|before| read(before))
            .map(crate::audit::digest_canonical_json),
        changed: targets.map(|targets| targets.iter().any(|target| target["changed"] == true)),
        target_results: targets.map(|targets| {
            let mut results = AuditTargetResults::default();
            for target in targets {
                let counter = match target["failure"].as_str() {
                    Some("conflict") => &mut results.conflict,
                    Some(_) => &mut results.failed,
                    None if target["changed"] == true => &mut results.applied,
                    None => &mut results.unchanged,
                };
                *counter = counter.saturating_add(1);
            }
            results
        }),
    }
}

pub(crate) mod admin_session;
mod admission;
mod execution;
mod idempotency;
mod plan_binding;
mod remaining;
mod result_lookup;

pub(crate) use admin_session::AdminMutationToolFactory;
use admission::Admission;
use idempotency::execute_admitted;
use idempotency::IdempotencyIdentity;
use idempotency::IdempotencyState;
#[cfg(test)]
pub(crate) use remaining::OperationBoundMutationAdmin;
#[cfg(test)]
pub(crate) use remaining::Planned;
pub(crate) use result_lookup::ResultLookup;

#[cfg(test)]
pub(crate) use MutationToolRequest as UpsertRequest;
#[cfg(test)]
pub(crate) use MutationToolResponse as UpsertResponse;
#[cfg(test)]
pub(crate) use MutationToolSession as UpsertSession;
#[cfg(test)]
pub(crate) use MutationToolSessionFactory as UpsertSessionFactory;

fn topic_before(
    args: &tools::UpsertTopicArgs,
    targets: Vec<admin::MetadataPreflightTarget<admin::TopicReplacement>>,
) -> BTreeMap<String, tools::VisibleState<tools::TopicReplacement>> {
    let mut states = args
        .broker_names
        .iter()
        .cloned()
        .map(|broker| (broker, tools::VisibleState::Unknown))
        .collect::<BTreeMap<_, _>>();
    for target in targets {
        states.insert(target.broker_name, topic_visible_state(target.state, target.current));
    }
    states
}

fn group_before(
    args: &tools::UpsertConsumerGroupArgs,
    targets: Vec<admin::MetadataPreflightTarget<admin::SubscriptionGroupReplacement>>,
) -> BTreeMap<String, tools::VisibleState<tools::ConsumerGroupReplacement>> {
    let mut states = args
        .broker_names
        .iter()
        .cloned()
        .map(|broker| (broker, tools::VisibleState::Unknown))
        .collect::<BTreeMap<_, _>>();
    for target in targets {
        states.insert(target.broker_name, group_visible_state(target.state, target.current));
    }
    states
}

fn topic_dry_run(
    args: &tools::UpsertTopicArgs,
    before: BTreeMap<String, tools::VisibleState<tools::TopicReplacement>>,
    failures: &[admin::MutationTargetFailure],
) -> tools::TopicMutationToolResponse {
    let failures = failure_map(failures);
    let aggregate_before = before.clone();
    let targets: Vec<_> = before
        .into_iter()
        .map(|(broker_name, before)| {
            let failure = failures.get(&broker_name).copied();
            tools::MutationTarget {
                target: tools::LogicalMutationTarget { broker_name },
                before,
                requested: args.replacement.clone(),
                after: None,
                applied: false,
                changed: false,
                persistence: tools::PersistenceState::NotRequired,
                verification: tools::VerificationState::NotPerformed,
                failure: failure.map(|(code, _)| code),
                retryable: failure.is_some_and(|(_, retryable)| retryable),
            }
        })
        .collect();
    let status = dry_run_status(targets.len(), failures.len());
    topic_response(
        args,
        tools::MutationMode::DryRun,
        status,
        aggregate_before,
        None,
        targets,
        Vec::new(),
    )
}

fn group_dry_run(
    args: &tools::UpsertConsumerGroupArgs,
    before: BTreeMap<String, tools::VisibleState<tools::ConsumerGroupReplacement>>,
    failures: &[admin::MutationTargetFailure],
) -> tools::ConsumerGroupMutationToolResponse {
    let failures = failure_map(failures);
    let aggregate_before = before.clone();
    let targets: Vec<_> = before
        .into_iter()
        .map(|(broker_name, before)| {
            let failure = failures.get(&broker_name).copied();
            tools::MutationTarget {
                target: tools::LogicalMutationTarget { broker_name },
                before,
                requested: args.replacement.clone(),
                after: None,
                applied: false,
                changed: false,
                persistence: tools::PersistenceState::NotRequired,
                verification: tools::VerificationState::NotPerformed,
                failure: failure.map(|(code, _)| code),
                retryable: failure.is_some_and(|(_, retryable)| retryable),
            }
        })
        .collect();
    let status = dry_run_status(targets.len(), failures.len());
    group_response(
        args,
        tools::MutationMode::DryRun,
        status,
        aggregate_before,
        None,
        targets,
        Vec::new(),
    )
}

fn topic_executed(
    args: &tools::UpsertTopicArgs,
    before: BTreeMap<String, tools::VisibleState<tools::TopicReplacement>>,
    outcome: admin::MetadataMutationReport,
    observed: Option<Vec<admin::MetadataPreflightTarget<admin::TopicReplacement>>>,
) -> tools::TopicMutationToolResponse {
    let aggregate_before = before.clone();
    let after = observed.map(|targets| topic_before(args, targets));
    let outcomes = outcome
        .targets
        .into_iter()
        .map(|target| (target.broker_name.clone(), target))
        .collect::<BTreeMap<_, _>>();
    let failures = failure_map(&outcome.failures);
    let targets = build_executed_targets(
        before,
        after.clone().unwrap_or_default(),
        outcomes,
        failures,
        args.replacement.clone(),
    );
    let mut warnings = Vec::new();
    if outcome.order_reconciled == Some(false) {
        warnings.push("topic order configuration was not reconciled".to_owned());
    }
    let mut status = execution_status(&targets);
    if !warnings.is_empty() && status == tools::MutationStatus::Applied {
        status = tools::MutationStatus::Partial;
    }
    topic_response(
        args,
        tools::MutationMode::Execute,
        status,
        aggregate_before,
        after,
        targets,
        warnings,
    )
}

fn group_executed(
    args: &tools::UpsertConsumerGroupArgs,
    before: BTreeMap<String, tools::VisibleState<tools::ConsumerGroupReplacement>>,
    outcome: admin::MetadataMutationReport,
    observed: Option<Vec<admin::MetadataPreflightTarget<admin::SubscriptionGroupReplacement>>>,
) -> tools::ConsumerGroupMutationToolResponse {
    let aggregate_before = before.clone();
    let after = observed.map(|targets| group_before(args, targets));
    let outcomes = outcome
        .targets
        .into_iter()
        .map(|target| (target.broker_name.clone(), target))
        .collect::<BTreeMap<_, _>>();
    let failures = failure_map(&outcome.failures);
    let targets = build_executed_targets(
        before,
        after.clone().unwrap_or_default(),
        outcomes,
        failures,
        args.replacement.clone(),
    );
    let status = execution_status(&targets);
    group_response(
        args,
        tools::MutationMode::Execute,
        status,
        aggregate_before,
        after,
        targets,
        Vec::new(),
    )
}

fn build_executed_targets<T: Clone + PartialEq>(
    before: BTreeMap<String, tools::VisibleState<T>>,
    after: BTreeMap<String, tools::VisibleState<T>>,
    mut outcomes: BTreeMap<String, admin::MetadataMutationTargetReport>,
    failures: BTreeMap<String, (tools::FailureCode, bool)>,
    requested: T,
) -> Vec<tools::MutationTarget<T>> {
    before
        .into_iter()
        .map(|(broker_name, before)| {
            let outcome = outcomes.remove(&broker_name);
            let applied = outcome.as_ref().is_some_and(|target| target.applied);
            let observed_matches = matches!(
                after.get(&broker_name),
                Some(tools::VisibleState::Present { value, .. }) if value == &requested
            );
            let failure = outcome
                .as_ref()
                .and_then(|target| target.failure.map(map_failure))
                .or_else(|| failures.get(&broker_name).map(|(code, _)| *code))
                .or_else(|| (applied && !observed_matches).then_some(tools::FailureCode::VerificationFailed));
            tools::MutationTarget {
                target: tools::LogicalMutationTarget {
                    broker_name: broker_name.clone(),
                },
                before,
                requested: requested.clone(),
                after: after.get(&broker_name).cloned(),
                applied,
                changed: outcome.as_ref().is_some_and(|target| target.changed),
                persistence: outcome
                    .as_ref()
                    .map(|target| map_persistence(target.persistence))
                    .unwrap_or(tools::PersistenceState::NotRequired),
                verification: if applied {
                    if observed_matches {
                        tools::VerificationState::Verified
                    } else {
                        tools::VerificationState::Failed
                    }
                } else {
                    outcome
                        .as_ref()
                        .map(|target| map_verification(target.verification))
                        .unwrap_or(tools::VerificationState::Failed)
                },
                failure,
                retryable: outcome.as_ref().is_some_and(|target| target.retryable)
                    || failures.get(&broker_name).is_some_and(|(_, retryable)| *retryable),
            }
        })
        .collect()
}

fn execution_status<T>(targets: &[tools::MutationTarget<T>]) -> tools::MutationStatus {
    let succeeded = targets.iter().filter(|target| target.failure.is_none()).count();
    let failed = targets.len().saturating_sub(succeeded);
    if failed == 0 {
        tools::MutationStatus::Applied
    } else if succeeded > 0 {
        tools::MutationStatus::Partial
    } else if targets
        .iter()
        .all(|target| target.failure == Some(tools::FailureCode::Conflict))
    {
        tools::MutationStatus::Conflict
    } else {
        tools::MutationStatus::Failed
    }
}

fn dry_run_status(target_count: usize, failure_count: usize) -> tools::MutationStatus {
    let succeeded = target_count.saturating_sub(failure_count);
    if failure_count == 0 {
        tools::MutationStatus::Planned
    } else if succeeded == 0 {
        tools::MutationStatus::Failed
    } else {
        tools::MutationStatus::Partial
    }
}

fn topic_response(
    args: &tools::UpsertTopicArgs,
    mode: tools::MutationMode,
    status: tools::MutationStatus,
    before: BTreeMap<String, tools::VisibleState<tools::TopicReplacement>>,
    after: Option<BTreeMap<String, tools::VisibleState<tools::TopicReplacement>>>,
    targets: Vec<tools::MutationTarget<tools::TopicReplacement>>,
    warnings: Vec<String>,
) -> tools::TopicMutationToolResponse {
    let mut brokers = args.broker_names.clone();
    brokers.sort();
    tools::MutationToolResponse {
        schema_version: tools::MutationResultSchemaVersion::V1,
        operation: tools::TopicUpsertOperation::TopicUpsert,
        cluster: args.cluster.clone(),
        mode,
        status,
        error_code: tools::response_error_code(status, targets.iter().map(|target| target.failure)),
        target: tools::TopicMutationResource {
            topic: args.topic.clone(),
            brokers,
        },
        before,
        requested: args.replacement.clone(),
        after,
        targets,
        warnings,
    }
}

fn group_response(
    args: &tools::UpsertConsumerGroupArgs,
    mode: tools::MutationMode,
    status: tools::MutationStatus,
    before: BTreeMap<String, tools::VisibleState<tools::ConsumerGroupReplacement>>,
    after: Option<BTreeMap<String, tools::VisibleState<tools::ConsumerGroupReplacement>>>,
    targets: Vec<tools::MutationTarget<tools::ConsumerGroupReplacement>>,
    warnings: Vec<String>,
) -> tools::ConsumerGroupMutationToolResponse {
    let mut brokers = args.broker_names.clone();
    brokers.sort();
    tools::MutationToolResponse {
        schema_version: tools::MutationResultSchemaVersion::V1,
        operation: tools::ConsumerGroupUpsertOperation::ConsumerGroupUpsert,
        cluster: args.cluster.clone(),
        mode,
        status,
        error_code: tools::response_error_code(status, targets.iter().map(|target| target.failure)),
        target: tools::ConsumerGroupMutationResource {
            consumer_group: args.consumer_group.clone(),
            brokers,
        },
        before,
        requested: args.replacement.clone(),
        after,
        targets,
        warnings,
    }
}

fn topic_visible_state(
    state: admin::ExpectedState,
    current: Option<admin::TopicReplacement>,
) -> tools::VisibleState<tools::TopicReplacement> {
    match (state, current) {
        (admin::ExpectedState::Absent, None) => tools::VisibleState::Absent,
        (admin::ExpectedState::Present { version }, Some(value)) => tools::VisibleState::Present {
            version,
            value: map_topic_from_admin(value),
        },
        _ => tools::VisibleState::Unknown,
    }
}

fn group_visible_state(
    state: admin::ExpectedState,
    current: Option<admin::SubscriptionGroupReplacement>,
) -> tools::VisibleState<tools::ConsumerGroupReplacement> {
    match (state, current) {
        (admin::ExpectedState::Absent, None) => tools::VisibleState::Absent,
        (admin::ExpectedState::Present { version }, Some(value)) => tools::VisibleState::Present {
            version,
            value: map_group_from_admin(value),
        },
        _ => tools::VisibleState::Unknown,
    }
}

fn failure_map(failures: &[admin::MutationTargetFailure]) -> BTreeMap<String, (tools::FailureCode, bool)> {
    failures
        .iter()
        .map(|failure| {
            (
                failure.broker_name.clone(),
                (map_failure(failure.code), failure.retryable),
            )
        })
        .collect()
}

fn map_failure(code: admin::MutationFailureCode) -> tools::FailureCode {
    match code {
        admin::MutationFailureCode::Conflict => tools::FailureCode::Conflict,
        admin::MutationFailureCode::InvalidData => tools::FailureCode::InvalidData,
        admin::MutationFailureCode::Unavailable => tools::FailureCode::Unavailable,
        admin::MutationFailureCode::PersistenceFailed => tools::FailureCode::PersistenceFailed,
        admin::MutationFailureCode::VerificationFailed => tools::FailureCode::VerificationFailed,
        admin::MutationFailureCode::OrderReconciliationFailed => tools::FailureCode::OrderReconciliationFailed,
    }
}

fn map_persistence(state: admin::MutationPersistenceState) -> tools::PersistenceState {
    match state {
        admin::MutationPersistenceState::NotRequired => tools::PersistenceState::NotRequired,
        admin::MutationPersistenceState::Persisted => tools::PersistenceState::Persisted,
        admin::MutationPersistenceState::Failed => tools::PersistenceState::Failed,
        admin::MutationPersistenceState::Unconfirmed => tools::PersistenceState::Unconfirmed,
    }
}

fn map_verification(state: admin::MutationVerificationState) -> tools::VerificationState {
    match state {
        admin::MutationVerificationState::NotPerformed => tools::VerificationState::NotPerformed,
        admin::MutationVerificationState::Verified => tools::VerificationState::Verified,
        admin::MutationVerificationState::Failed => tools::VerificationState::Failed,
    }
}

fn map_topic_to_admin(value: &tools::TopicReplacement) -> admin::TopicReplacement {
    admin::TopicReplacement {
        read_queue_nums: value.read_queue_nums,
        write_queue_nums: value.write_queue_nums,
        perm: value.perm,
        order: value.order,
        message_type: match value.message_type {
            tools::TopicMessageType::Normal => admin::TopicMessageType::Normal,
            tools::TopicMessageType::Fifo => admin::TopicMessageType::Fifo,
            tools::TopicMessageType::Delay => admin::TopicMessageType::Delay,
            tools::TopicMessageType::Transaction => admin::TopicMessageType::Transaction,
            tools::TopicMessageType::Unspecified => admin::TopicMessageType::Unspecified,
        },
    }
}

fn map_topic_from_admin(value: admin::TopicReplacement) -> tools::TopicReplacement {
    tools::TopicReplacement {
        read_queue_nums: value.read_queue_nums,
        write_queue_nums: value.write_queue_nums,
        perm: value.perm,
        order: value.order,
        message_type: match value.message_type {
            admin::TopicMessageType::Normal => tools::TopicMessageType::Normal,
            admin::TopicMessageType::Fifo => tools::TopicMessageType::Fifo,
            admin::TopicMessageType::Delay => tools::TopicMessageType::Delay,
            admin::TopicMessageType::Transaction => tools::TopicMessageType::Transaction,
            admin::TopicMessageType::Unspecified => tools::TopicMessageType::Unspecified,
        },
    }
}

fn map_group_to_admin(value: &tools::ConsumerGroupReplacement) -> admin::SubscriptionGroupReplacement {
    admin::SubscriptionGroupReplacement {
        consume_enable: value.consume_enable,
        consume_from_min_enable: value.consume_from_min_enable,
        consume_broadcast_enable: value.consume_broadcast_enable,
        consume_message_orderly: value.consume_message_orderly,
        retry_queue_nums: value.retry_queue_nums,
        retry_max_times: value.retry_max_times,
        broker_id: value.broker_id,
        which_broker_when_consume_slowly: value.which_broker_when_consume_slowly,
        notify_consumer_ids_changed_enable: value.notify_consumer_ids_changed_enable,
        group_sys_flag: value.group_sys_flag,
        consume_timeout_minute: value.consume_timeout_minute,
    }
}

fn map_group_from_admin(value: admin::SubscriptionGroupReplacement) -> tools::ConsumerGroupReplacement {
    tools::ConsumerGroupReplacement {
        consume_enable: value.consume_enable,
        consume_from_min_enable: value.consume_from_min_enable,
        consume_broadcast_enable: value.consume_broadcast_enable,
        consume_message_orderly: value.consume_message_orderly,
        retry_queue_nums: value.retry_queue_nums,
        retry_max_times: value.retry_max_times,
        broker_id: value.broker_id,
        which_broker_when_consume_slowly: value.which_broker_when_consume_slowly,
        notify_consumer_ids_changed_enable: value.notify_consumer_ids_changed_enable,
        group_sys_flag: value.group_sys_flag,
        consume_timeout_minute: value.consume_timeout_minute,
    }
}

#[cfg(test)]
mod tests;
