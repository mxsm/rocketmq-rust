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

use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::read_client_adapter::{
    ClientRuntime, DoctorReport, DoctorStatus, ReadAdminBuilder, ReadAdminSession,
};

use super::{References, Selected, TlsPolicy};
use crate::commands::task::{Data, DecimalCount, DoctorOutput, Operation, Report, Setup, Status};

static SESSION_ID: AtomicU64 = AtomicU64::new(0);

impl References {
    fn resolve(&self) -> Option<AdminCredentials> {
        let required = |key: &str| std::env::var(key).ok().filter(|value| !value.trim().is_empty());
        let token = match &self.security_token_env {
            Some(name) => Some(required(name)?),
            None => None,
        };
        AdminCredentials::try_new(required(&self.access_key_env)?, required(&self.secret_key_env)?, token).ok()
    }
}

impl Selected {
    pub(in crate::commands) async fn open(
        &self,
        runtime: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Setup), (Setup, Status, &'static str)> {
        if self.tls == TlsPolicy::Required && !cfg!(feature = "tls") {
            return Err((Setup::TlsUnavailable, Status::Invalid, "tls"));
        }
        // A unique instance prevents the SDK pool from sharing an authenticated
        // connection with a different context in an embedded process.
        let id = SESSION_ID.fetch_add(1, Ordering::Relaxed);
        let mut builder = ReadAdminBuilder::new(runtime)
            .namesrv_addr(self.request.nameserver())
            .instance_name(format!("admin-doctor-{id}"))
            .admin_group(format!("admin-doctor-{id}"))
            .vip_channel_enabled(false)
            .timeout_millis(2_000);
        builder = match self.tls {
            TlsPolicy::Disabled => builder.use_tls(false),
            TlsPolicy::Required => builder.require_verified_tls(),
        };
        let setup = if let Some(references) = &self.credentials {
            let Some(credentials) = references.resolve() else {
                return Err((Setup::MissingCredential, Status::Invalid, "credentials"));
            };
            builder = builder.credentials(credentials);
            Setup::ReferencesResolved
        } else {
            Setup::Anonymous
        };
        builder
            .build_and_start()
            .await
            .map(|session| (session, setup))
            .map_err(|_| (Setup::SessionFailed, Status::Failed, "session"))
    }

    pub(crate) async fn doctor(&self, runtime: Arc<ClientRuntime>, cancelled: impl Future<Output = ()>) -> Report {
        let (mut session, setup) = match self.open(runtime).await {
            Ok(opened) => opened,
            Err((setup, status, stage)) => return self.preflight(setup, status, stage),
        };
        let result = session.doctor_until(&self.request, cancelled).await;
        session.shutdown().await;
        match result {
            Ok(ControlFlow::Continue(observation)) => self.observed(setup, observation),
            Ok(ControlFlow::Break(observation)) => self.observed(Setup::Cancelled, observation),
            Err(_) => self.preflight(Setup::SessionFailed, Status::Failed, "session"),
        }
    }

    fn output(&self, setup: Setup) -> DoctorOutput {
        DoctorOutput {
            context: self.context(),
            setup,
            identity: DoctorStatus::NotChecked,
            route: DoctorStatus::NotChecked,
            masters: self
                .request
                .masters()
                .map(|name| (name.to_owned(), DoctorStatus::NotChecked))
                .collect(),
            attempted: Some(0),
            succeeded: Some(0),
            deadline_ms: None,
            probe_messages_sent: DecimalCount(0),
            write_access: "not_tested",
        }
    }

    pub(crate) fn preflight(&self, setup: Setup, status: Status, stage: &'static str) -> Report {
        let mut report = Report::new(Operation::Doctor, status, Data::Doctor(Box::new(self.output(setup))));
        report.scope.context = Some(self.name.clone());
        report.coverage.expected_sources = Some(self.request.masters().len());
        report.record("task", stage, false);
        report
    }

    fn observed(&self, setup: Setup, observation: DoctorReport) -> Report {
        let passed = observation
            .masters
            .values()
            .filter(|s| **s == DoctorStatus::Passed)
            .count();
        let status = if setup == Setup::Cancelled {
            Status::Cancelled
        } else {
            diagnosis(&observation, passed)
        };
        let mut report = Report::new(Operation::Doctor, status, Data::Empty);
        report.scope.context = Some(self.name.clone());
        report.coverage.expected_sources = Some(observation.masters.len());
        if setup != Setup::Cancelled || observation.route == DoctorStatus::Passed {
            report.coverage.observed_sources = Some(passed);
        }
        if setup == Setup::Cancelled && observation.attempted == 0 {
            report.record("task", "checks", false);
        }
        // A missing ID-zero member is evidence from discovery until the
        // configured topic route has passed and runtime checks can begin.
        let master_stage = if observation.route == DoctorStatus::Passed {
            "runtime"
        } else {
            "identity"
        };
        for (target, stage, result) in [
            ("nameserver", "identity", observation.identity),
            ("nameserver", "route", observation.route),
        ]
        .into_iter()
        .chain(
            observation
                .masters
                .iter()
                .map(|(name, s)| (name.as_str(), master_stage, *s)),
        ) {
            use DoctorStatus::*;
            let warning = match result {
                Passed | NotChecked => continue,
                Interrupted => "read_interrupted",
                ClusterMismatch => "cluster_mismatch",
                MasterMissing => "master_missing",
                UnexpectedMaster => "unexpected_master",
                Duplicate => "duplicate_identity",
                InvalidEvidence => "invalid_evidence",
                RouteMissing => "route_missing",
                RouteMismatch => "route_mismatch",
                Denied => "permission_denied",
                Timeout => "source_timeout",
                Unavailable => "source_unavailable",
                DeadlineSkipped => "deadline_reached",
                BudgetExhausted => "budget_exhausted",
            };
            if !report.warnings.contains(&warning) {
                report.warnings.push(warning);
            }
            report.record(target, stage, matches!(result, Timeout | Unavailable | DeadlineSkipped));
        }
        report.data = Data::Doctor(Box::new(DoctorOutput {
            identity: observation.identity,
            route: observation.route,
            masters: observation.masters,
            attempted: Some(observation.attempted),
            succeeded: Some(observation.succeeded),
            deadline_ms: Some(observation.deadline_ms),
            ..self.output(setup)
        }));
        report
    }
}

fn diagnosis(observation: &DoctorReport, passed: usize) -> Status {
    let mut outcomes = [observation.identity, observation.route]
        .into_iter()
        .chain(observation.masters.values().copied());
    if observation.complete() {
        Status::Complete
    } else if outcomes.clone().any(|s| s == DoctorStatus::Denied) {
        Status::Denied
    } else if observation.route == DoctorStatus::RouteMissing {
        Status::NotFound
    } else if passed > 0 {
        Status::Partial
    } else if outcomes
        .clone()
        .any(|s| matches!(s, DoctorStatus::Timeout | DoctorStatus::DeadlineSkipped))
        && outcomes.all(|s| {
            matches!(
                s,
                DoctorStatus::Passed | DoctorStatus::NotChecked | DoctorStatus::Timeout | DoctorStatus::DeadlineSkipped
            )
        })
    {
        Status::Timeout
    } else {
        Status::Failed
    }
}
