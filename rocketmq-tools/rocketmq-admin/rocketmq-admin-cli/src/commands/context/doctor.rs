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

use rocketmq_admin_core::named_context::ContextOpenError;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorReport, DoctorStatus, ReadAdminSession};

use super::Selected;
use crate::commands::task::{Data, DecimalCount, DoctorOutput, Operation, Report, Setup, Status};

impl Selected {
    pub(in crate::commands) async fn open(
        &self,
        runtime: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Setup), (Setup, Status, &'static str)> {
        // Another workspace dependency can enable Core TLS independently of the CLI.
        if self.target.requires_tls() && !cfg!(feature = "tls") {
            return Err((Setup::TlsUnavailable, Status::Invalid, "tls"));
        }
        let (session, credentials) = self.target.open(runtime).await.map_err(|error| match error {
            ContextOpenError::TlsUnavailable => (Setup::TlsUnavailable, Status::Invalid, "tls"),
            ContextOpenError::MissingCredential => (Setup::MissingCredential, Status::Invalid, "credentials"),
            ContextOpenError::SessionFailed => (Setup::SessionFailed, Status::Failed, "session"),
        })?;
        let setup = if credentials.is_some() {
            Setup::ReferencesResolved
        } else {
            Setup::Anonymous
        };
        Ok((session, setup))
    }

    pub(crate) async fn doctor(&self, runtime: Arc<ClientRuntime>, cancelled: impl Future<Output = ()>) -> Report {
        let (mut session, setup) = match self.open(runtime).await {
            Ok(opened) => opened,
            Err((setup, status, stage)) => return self.preflight(setup, status, stage),
        };
        let result = session.doctor_until(self.target.request(), cancelled).await;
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
                .target
                .request()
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
        report.scope.context = Some(self.target.name().to_owned());
        report.coverage.expected_sources = Some(self.target.request().masters().len());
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
        report.scope.context = Some(self.target.name().to_owned());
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
