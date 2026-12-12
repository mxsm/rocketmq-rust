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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorReport, DoctorStatus, ReadAdminBuilder};
use rocketmq_error::{Error, Result};
use serde::Serialize;

use super::{ContextReport, References, Selected, TlsPolicy};
use crate::rocketmq_cli::write_local_output;

static SESSION_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Setup {
    Anonymous,
    ReferencesResolved,
    MissingCredential,
    TlsUnavailable,
    SessionFailed,
}

#[derive(Serialize)]
struct DoctorOutput<'a> {
    context: ContextReport<'a>,
    setup: Setup,
    observation: Option<DoctorReport>,
}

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
    pub(crate) async fn doctor(&self, runtime: Arc<ClientRuntime>) -> Result<()> {
        let mut output = DoctorOutput {
            context: self.report(),
            setup: Setup::Anonymous,
            observation: None,
        };
        if self.tls == TlsPolicy::Required && !cfg!(feature = "tls") {
            output.setup = Setup::TlsUnavailable;
            return output.finish();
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
        if let Some(references) = &self.credentials {
            let Some(credentials) = references.resolve() else {
                output.setup = Setup::MissingCredential;
                return output.finish();
            };
            builder = builder.credentials(credentials);
            output.setup = Setup::ReferencesResolved;
        }

        let Ok(mut session) = builder.build_and_start().await else {
            output.setup = Setup::SessionFailed;
            return output.finish();
        };
        let result = session.doctor(&self.request).await;
        session.shutdown().await;
        match result {
            Ok(report) => output.observation = Some(report),
            Err(_) => output.setup = Setup::SessionFailed,
        }
        output.finish()
    }
}

impl DoctorOutput<'_> {
    fn finish(&self) -> Result<()> {
        let mut lines = vec![
            format!("Read-only checks | {} | No probe messages", self.context.context),
            format!("Expected cluster  {}", self.context.expected_cluster),
            format!("Config file       {}", self.context.source),
        ];
        let failure = if let Some(report) = &self.observation {
            let passed = report
                .masters
                .values()
                .filter(|result| **result == DoctorStatus::Passed)
                .count();
            let complete = report.complete();
            if complete {
                lines.push("[Matched] The observed cluster matches the selected context.".to_owned());
            } else {
                lines.push(
                    "[Incomplete] Identity or read coverage is unverified. Do not proceed with changes.".to_owned(),
                );
            }
            lines.push(format!("Cluster identity  {}", label(report.identity)));
            if report.identity == DoctorStatus::Passed {
                lines.push(format!("Observed cluster  {}", self.context.expected_cluster));
            }
            lines.push(format!(
                "NameServer route  {}  {}",
                label(report.route),
                self.context.route_topic
            ));
            lines.push(format!(
                "Broker metadata   {passed} of {} expected masters responded.",
                report.masters.len()
            ));
            for (name, status) in &report.masters {
                if *status != DoctorStatus::Passed {
                    lines.push(format!("Missing coverage  {name}  {}", label(*status)));
                }
            }
            lines.push(format!(
                "Read budget       {} of {} attempted, {} successful, {} ms total limit",
                report.attempted, report.request_limit, report.succeeded, report.deadline_ms
            ));
            let mut outcomes = [report.identity, report.route]
                .into_iter()
                .chain(report.masters.values().copied());
            if complete {
                None
            } else if outcomes.clone().any(|s| s == DoctorStatus::Denied) {
                Some(&rocketmq_error::AUTH_PERMISSION_DENIED)
            } else if passed == 0
                && outcomes.any(|s| matches!(s, DoctorStatus::Timeout | DoctorStatus::DeadlineSkipped))
            {
                Some(&rocketmq_error::CORE_OPERATION_TIMED_OUT)
            } else {
                Some(&rocketmq_error::CORE_SERVICE_FAILED)
            }
        } else {
            lines.push("[Incomplete] No verified identity. Do not proceed with changes.".to_owned());
            lines.push(format!(
                "Read budget       0 of {} attempted",
                self.context.request_limit
            ));
            Some(match self.setup {
                Setup::MissingCredential | Setup::TlsUnavailable => &rocketmq_error::CORE_ARGUMENT_INVALID,
                _ => &rocketmq_error::CORE_SERVICE_FAILED,
            })
        };
        lines.push(
            match self.setup {
                Setup::Anonymous => "Credentials       Anonymous read",
                Setup::ReferencesResolved => "Credentials       Environment references resolved. Values hidden.",
                Setup::MissingCredential => {
                    "Credentials       A referenced environment variable is missing, blank or invalid."
                }
                Setup::TlsUnavailable => {
                    "TLS               Required but unavailable. Build the CLI with --features tls."
                }
                Setup::SessionFailed => "Session           Read-only session unavailable.",
            }
            .to_owned(),
        );
        lines.push("Write access      NOT TESTED. No mutation was attempted.".to_owned());
        lines.push("A successful read does not prove write permission. Probe messages sent  0".to_owned());
        let mut text = lines.join("\n");
        text.push('\n');
        write_local_output(text.as_bytes())?;
        if let Some(descriptor) = failure {
            return Err(Error::new(descriptor));
        }
        Ok(())
    }
}

fn label(status: DoctorStatus) -> &'static str {
    match status {
        DoctorStatus::Passed => "PASS",
        DoctorStatus::NotChecked => "NOT CHECKED",
        DoctorStatus::ClusterMismatch => "CLUSTER MISMATCH",
        DoctorStatus::MasterMissing => "MISSING MASTER",
        DoctorStatus::UnexpectedMaster => "UNEXPECTED MASTER",
        DoctorStatus::Duplicate => "DUPLICATE IDENTITY",
        DoctorStatus::InvalidEvidence => "INVALID EVIDENCE",
        DoctorStatus::RouteMissing => "ROUTE MISSING",
        DoctorStatus::RouteMismatch => "ROUTE MISMATCH",
        DoctorStatus::Denied => "PERMISSION DENIED",
        DoctorStatus::Timeout => "TIMED OUT",
        DoctorStatus::DeadlineSkipped => "NOT CHECKED (deadline reached)",
        DoctorStatus::Unavailable => "UNAVAILABLE",
        DoctorStatus::BudgetExhausted => "NOT CHECKED (budget exhausted)",
    }
}
