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

//! The endpoint pins, transport policy and signing source travel together.
//! A window reuses its startup credentials. A CLI invocation resolves only
//! the selected context's references when it opens a session.
use std::future::Future;
use std::sync::Arc;

use futures::future::Shared;
use futures::FutureExt;

use crate::core::security::AdminCredentials;
use crate::named_context::{ContextOpenError, NamedContext};
use crate::read_client_adapter::{ClientRuntime, DoctorRequest, ReadAdminSession};

use super::{ContextReport, Report, Setup, Status, Stop};

#[derive(Clone)]
enum Source {
    Selected {
        context: NamedContext,
        explicit: bool,
        tls_available: bool,
    },
    Verified {
        name: String,
        request: DoctorRequest,
        requires_tls: bool,
        credentials: Option<AdminCredentials>,
    },
}

/// A pinned read target. It cannot be serialized or debug-printed.
#[derive(Clone)]
pub struct Target(Source);

impl Target {
    /// Bind a local context before resolving its references. Pass the caller's
    /// own TLS feature gate even when another dependency enabled Core TLS.
    pub fn selected(context: &NamedContext, explicit: bool, tls_available: bool) -> Self {
        Self(Source::Selected {
            context: context.clone(),
            explicit,
            tls_available,
        })
    }

    /// Reuse the exact name, pins, TLS policy and credentials verified at startup.
    /// No environment variables are read when the target opens its session.
    pub fn verified(
        name: &str,
        scope: &DoctorRequest,
        requires_tls: bool,
        credentials: Option<AdminCredentials>,
    ) -> Self {
        Self(Source::Verified {
            name: name.to_owned(),
            request: scope.clone(),
            requires_tls,
            credentials,
        })
    }

    pub(super) fn name(&self) -> &str {
        match &self.0 {
            Source::Selected { context, .. } => context.name(),
            Source::Verified { name, .. } => name,
        }
    }

    pub(super) fn request(&self) -> &DoctorRequest {
        match &self.0 {
            Source::Selected { context, .. } => context.request(),
            Source::Verified { request, .. } => request,
        }
    }

    /// Summarize the local configuration without resolving credentials.
    pub fn context(&self) -> ContextReport {
        let request = self.request();
        let (source, requires_tls, configured) = match &self.0 {
            Source::Selected { context, explicit, .. } => (
                if *explicit { "explicit" } else { "profile" },
                context.requires_tls(),
                context.has_references(),
            ),
            Source::Verified {
                requires_tls,
                credentials,
                ..
            } => ("verified", *requires_tls, credentials.is_some()),
        };
        ContextReport {
            source,
            expected_cluster: request.cluster().to_owned(),
            nameserver: request.nameserver().to_owned(),
            route_topic: request.topic().to_owned(),
            expected_masters: request.masters().map(str::to_owned).collect(),
            tls: if requires_tls { "required" } else { "disabled" },
            environment_references_configured: configured,
            request_limit: request.request_limit(),
        }
    }

    /// SDK startup is not cancellation-safe. If the stop wins during startup,
    /// take ownership and drain the session before returning to the caller.
    pub(super) async fn open_until(
        &self,
        runtime: Arc<ClientRuntime>,
        stop: &Shared<impl Future<Output = Stop>>,
        stage: &'static str,
    ) -> Result<ReadAdminSession, Box<Report>> {
        if let Some(reason) = stop.clone().now_or_never() {
            return Err(Box::new(reason.report_at(stage)));
        }
        let mut open = std::pin::pin!(self.open(runtime));
        tokio::select! {
            biased;
            reason = stop.clone() => {
                if let Ok((mut session, _)) = open.await {
                    session.shutdown().await;
                }
                Err(Box::new(reason.report_at(stage)))
            }
            result = &mut open => result
                .map(|(session, _)| session)
                .map_err(|(_, status, stage)| Box::new(Report::failure(status, stage))),
        }
    }

    /// Start an isolated read session. The caller must drain it with
    /// `shutdown` on every path after a successful open.
    ///
    /// # Errors
    /// Returns a setup status and stage without any credentials or addresses.
    pub async fn open(
        &self,
        runtime: Arc<ClientRuntime>,
    ) -> Result<(ReadAdminSession, Setup), (Setup, Status, &'static str)> {
        let (session, signed) = match &self.0 {
            Source::Selected {
                context, tls_available, ..
            } => {
                if context.requires_tls() && !tls_available {
                    return Err((Setup::TlsUnavailable, Status::Invalid, "tls"));
                }
                context
                    .open(runtime)
                    .await
                    .map(|(session, credentials)| (session, credentials.is_some()))
            }
            Source::Verified {
                request,
                requires_tls,
                credentials,
                ..
            } => NamedContext::open_pinned(runtime, request, *requires_tls, credentials.clone())
                .await
                .map(|session| (session, credentials.is_some())),
        }
        .map_err(|error| match error {
            ContextOpenError::TlsUnavailable => (Setup::TlsUnavailable, Status::Invalid, "tls"),
            ContextOpenError::MissingCredential => (Setup::MissingCredential, Status::Invalid, "credentials"),
            ContextOpenError::SessionFailed => (Setup::SessionFailed, Status::Failed, "session"),
        })?;
        Ok((
            session,
            if signed {
                Setup::ReferencesResolved
            } else {
                Setup::Anonymous
            },
        ))
    }
}
