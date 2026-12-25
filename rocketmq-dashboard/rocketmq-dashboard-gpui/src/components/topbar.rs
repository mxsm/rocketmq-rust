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

//! Safe real connection labels shown by the shell Topbar.

use std::fmt;

use rocketmq_dashboard_common::{AdminSessionStatus, ConnectionScope, EndpointAvailability};

use crate::components::status_badge::BadgeTone;
use crate::i18n::tr;
use crate::services::{GlobalConnectionState, SessionState};

/// Complete non-sensitive Topbar projection.
#[derive(Clone, PartialEq, Eq)]
pub struct ConnectionSummary {
    /// Persisted configuration generation rendered independently of endpoint values.
    pub revision: u64,
    nameserver_configured: bool,
    scope_configured: bool,
    uses_proxy: bool,
    signed_in: bool,
    /// Name of the selected environment, or the selected NameServer without an environment.
    pub environment: String,
    /// Selected NameServer or explicit absence.
    pub nameserver: String,
    /// Active NameServer/Proxy query scope.
    pub scope: String,
    /// TLS state.
    pub tls: &'static str,
    /// Local dashboard session state.
    pub session: &'static str,
    /// Real Admin provider lifecycle state for the same revision.
    pub admin_session: AdminSessionStatus,
    /// Current availability result.
    pub health: &'static str,
}

/// One row of the connection panel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionField {
    /// Stable selector of the row.
    pub id: &'static str,
    pub label: &'static str,
    pub value: String,
}

impl fmt::Debug for ConnectionSummary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionSummary")
            .field("revision", &self.revision)
            .field("nameserver_configured", &self.nameserver_configured)
            .field("scope_configured", &self.scope_configured)
            .field("tls", &self.tls)
            .field("signed_in", &self.signed_in)
            .field("admin_session", &self.admin_session)
            .field("health", &self.health)
            .finish()
    }
}

impl ConnectionSummary {
    /// Projects only safe global/session values.
    pub fn from_state(state: &GlobalConnectionState, session: &SessionState) -> Self {
        let nameserver = state
            .config
            .current_nameserver
            .clone()
            .unwrap_or_else(|| tr("Not configured").into());
        let environment = state
            .environments
            .as_ref()
            .and_then(|catalog| catalog.profiles.iter().find(|profile| profile.id == catalog.active_id))
            .map_or_else(|| nameserver.clone(), |profile| profile.name.clone());
        let scope = match state.config.scope {
            ConnectionScope::NameServer => "NameServer".into(),
            ConnectionScope::Proxy => state
                .config
                .current_proxy
                .as_ref()
                .map_or_else(|| tr("Proxy not configured").into(), |proxy| format!("Proxy {proxy}")),
        };
        let signed_in = state.config.auth.enabled && session.is_authenticated();
        let session = if !state.config.auth.enabled {
            "Auth off"
        } else if signed_in {
            "Signed in"
        } else {
            "Signed out"
        };
        let health = match state.health.as_ref().map(|health| health.availability) {
            None if state.session.status == AdminSessionStatus::Failed => "Unavailable",
            None | Some(EndpointAvailability::Unknown) => "Health unknown",
            Some(EndpointAvailability::Available) => "Available",
            Some(EndpointAvailability::Unavailable) => "Unavailable",
        };
        Self {
            revision: state.config.revision,
            nameserver_configured: state.config.current_nameserver.is_some(),
            scope_configured: state.config.scope == ConnectionScope::NameServer || state.config.current_proxy.is_some(),
            uses_proxy: state.config.scope == ConnectionScope::Proxy,
            signed_in,
            environment,
            nameserver,
            scope,
            tls: if state.config.transport.use_tls { "On" } else { "Off" },
            session,
            admin_session: state.session.status.clone(),
            health,
        }
    }

    /// Lifecycle of the Admin connection without formatting the full state.
    pub const fn admin_session_label(&self) -> &'static str {
        match self.admin_session {
            AdminSessionStatus::NotConfigured => "Not configured",
            AdminSessionStatus::Connecting => "Connecting",
            AdminSessionStatus::Connected => "Ready",
            AdminSessionStatus::Failed => "Failed",
            AdminSessionStatus::Closed => "Closed",
        }
    }

    /// State shown permanently in the Topbar. A failure is never reachable only through the panel.
    pub fn status(&self) -> (BadgeTone, &'static str) {
        if !self.nameserver_configured {
            return (BadgeTone::Warning, "Not configured");
        }
        if !self.scope_configured {
            return (BadgeTone::Warning, "No Proxy selected");
        }
        match self.admin_session {
            AdminSessionStatus::Connecting => (BadgeTone::Neutral, "Connecting"),
            AdminSessionStatus::Closed => (BadgeTone::Neutral, "Closed"),
            _ => (
                match self.health {
                    "Available" => BadgeTone::Success,
                    "Unavailable" => BadgeTone::Danger,
                    _ => BadgeTone::Neutral,
                },
                self.health,
            ),
        }
    }

    /// Whether the consumer queries of this environment go through a Proxy.
    pub const fn uses_proxy(&self) -> bool {
        self.uses_proxy
    }

    /// Every connection field in display order.
    pub fn fields(&self) -> [ConnectionField; 7] {
        let field = |id, label, value: &str| ConnectionField {
            id,
            label,
            value: value.to_owned(),
        };
        [
            field("connection-nameserver", "NameServer", &self.nameserver),
            field("connection-scope", "Query scope", &self.scope),
            field("connection-tls", "TLS", tr(self.tls)),
            field(
                "connection-revision",
                "Configuration revision",
                &self.revision.to_string(),
            ),
            field("connection-admin", "Admin connection", tr(self.admin_session_label())),
            field("connection-session", "Dashboard session", tr(self.session)),
            field("connection-health", "Availability", tr(self.health)),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unconfigured_state_is_never_rendered_as_an_empty_badge() {
        let summary = ConnectionSummary::from_state(&GlobalConnectionState::default(), &SessionState::signed_out());

        assert_eq!(summary.nameserver, "Not configured");
        assert_eq!(summary.scope, "NameServer");
        assert_eq!(summary.environment, "Not configured");
        assert_eq!(summary.status(), (BadgeTone::Warning, "Not configured"));
        assert_eq!(summary.session, "Auth off");
        assert_eq!(summary.admin_session, AdminSessionStatus::NotConfigured);
        assert_eq!(summary.health, "Health unknown");
    }

    #[test]
    fn a_proxy_scope_without_a_selected_proxy_is_not_reported_as_healthy() {
        let mut state = GlobalConnectionState::default();
        state.config.current_nameserver = Some("one:9876".into());
        state.config.scope = ConnectionScope::Proxy;
        state.session.status = AdminSessionStatus::Connected;
        let summary = ConnectionSummary::from_state(&state, &SessionState::signed_out());
        assert!(summary.uses_proxy());
        assert_eq!(summary.status(), (BadgeTone::Warning, "No Proxy selected"));

        state.config.current_proxy = Some("proxy:8080".into());
        let summary = ConnectionSummary::from_state(&state, &SessionState::signed_out());
        assert_eq!(summary.status(), (BadgeTone::Neutral, "Health unknown"));
    }

    #[test]
    fn projection_exposes_revision_and_real_session_failure_without_endpoint_debug() {
        let mut state = GlobalConnectionState::default();
        state.config.revision = 41;
        state.config.current_nameserver = Some("sensitive-name-server:9876".into());
        state.session.revision = 41;
        state.session.status = AdminSessionStatus::Connecting;
        let connecting = ConnectionSummary::from_state(&state, &SessionState::for_username("private-user".into()));

        assert_eq!(connecting.revision, 41);
        assert_eq!(connecting.admin_session_label(), "Connecting");
        assert_eq!(connecting.health, "Health unknown");

        state.session.status = AdminSessionStatus::Failed;
        let failed = ConnectionSummary::from_state(&state, &SessionState::for_username("private-user".into()));
        let debug = format!("{failed:?}");
        assert_eq!(failed.admin_session_label(), "Failed");
        assert_eq!(failed.health, "Unavailable");
        assert_eq!(failed.status(), (BadgeTone::Danger, "Unavailable"));
        for value in ["sensitive-name-server:9876", "private-user"] {
            assert!(!debug.contains(value));
        }
    }

    #[test]
    fn panel_fields_retain_revision_admin_and_health_semantics() {
        let mut state = GlobalConnectionState::default();
        state.config.revision = 7;
        state.config.current_nameserver = Some("127.0.0.1:9876".into());
        state.session.status = AdminSessionStatus::Connecting;
        let summary = ConnectionSummary::from_state(&state, &SessionState::signed_out());

        assert_eq!(summary.status(), (BadgeTone::Neutral, "Connecting"));
        let values = summary.fields().map(|field| field.value);
        assert_eq!(
            values,
            [
                "127.0.0.1:9876",
                "NameServer",
                "Off",
                "7",
                "Connecting",
                "Auth off",
                "Health unknown"
            ]
        );
    }
}
