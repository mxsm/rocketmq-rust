// Copyright 2023 The RocketMQ Rust Authors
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

use super::mutation_for;
use crate::config::WebMcpMode;
use crate::error::DashboardError;
use crate::model::AuditAction;
use crate::state::AppState;
use axum::extract::MatchedPath;
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::HeaderName;
use axum::middleware::Next;
use axum::response::Response;

pub(crate) const AGENT_TOOL_HEADER: HeaderName = HeaderName::from_static("x-dashboard-agent-tool");

#[derive(Clone, Default)]
pub(crate) enum RequestChannel {
    #[default]
    Ui,
    WebMcp {
        tool: String,
    },
}

// This header is for attribution and misuse prevention. It grants no permissions.
pub(crate) async fn agent_channel(mut request: Request, next: Next) -> Result<Response, DashboardError> {
    let channel = request_channel(request.headers())?;
    request.extensions_mut().insert(channel);
    Ok(next.run(request).await)
}

fn request_channel(headers: &HeaderMap) -> Result<RequestChannel, DashboardError> {
    let values = headers.get_all(AGENT_TOOL_HEADER);
    let mut values = values.iter();
    let Some(value) = values.next() else {
        return Ok(RequestChannel::Ui);
    };
    if values.next().is_some() {
        return Err(DashboardError::WebMcpToolHeaderInvalid);
    }
    let tool = value.to_str().map_err(|_| DashboardError::WebMcpToolHeaderInvalid)?;
    match tool.as_bytes() {
        [b'a'..=b'z', rest @ ..]
            if rest.len() < 30
                && rest
                    .iter()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_') =>
        {
            Ok(RequestChannel::WebMcp { tool: tool.to_owned() })
        }
        _ => Err(DashboardError::WebMcpToolHeaderInvalid),
    }
}

pub(crate) async fn webmcp_gate(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, DashboardError> {
    if matches!(
        request.extensions().get::<RequestChannel>(),
        Some(RequestChannel::WebMcp { .. })
    ) {
        let path = request.extensions().get::<MatchedPath>().map(MatchedPath::as_str);
        let mutation = path.and_then(|path| mutation_for(request.method(), path));
        if matches!(
            path,
            Some(
                "/api/consumers/{group}/clients/{clientId}/jstack"
                    | "/api/messages/dlq/export"
                    | "/api/auth/sessions"
                    | "/api/auth/sessions/revoke-all"
            )
        ) || mutation.is_some_and(|(action, _)| !agent_mutation_allowed(action))
        {
            return Err(DashboardError::WebMcpToolNotAllowed);
        }
        match state.webmcp_mode {
            WebMcpMode::Off => return Err(DashboardError::WebMcpDisabled),
            WebMcpMode::Read if mutation.is_some() => return Err(DashboardError::WebMcpWriteDisabled),
            WebMcpMode::Read | WebMcpMode::Write => {}
        }
    }
    Ok(next.run(request).await)
}

fn agent_mutation_allowed(action: AuditAction) -> bool {
    match action {
        AuditAction::TopicCreate
        | AuditAction::TopicUpdate
        | AuditAction::ConsumerCreate
        | AuditAction::ConsumerUpdate
        | AuditAction::ConsumerOffsetReset
        | AuditAction::TopicTestMessageSend => true,
        AuditAction::SessionCreate
        | AuditAction::SessionRevokeCurrent
        | AuditAction::SessionRevokeAll
        | AuditAction::ConfigNameserverReplace
        | AuditAction::ConfigNameserverAdd
        | AuditAction::ConfigNameserverSwitch
        | AuditAction::ConfigNameserverDelete
        | AuditAction::ConfigVipSet
        | AuditAction::ConfigTlsSet
        | AuditAction::ConfigProxyAdd
        | AuditAction::ConfigProxySwitch
        | AuditAction::ConfigProxyDelete
        | AuditAction::MonitorUpsert
        | AuditAction::MonitorDelete
        | AuditAction::TopicDelete
        | AuditAction::TopicDeleteFromBroker
        | AuditAction::TopicConsumerOffsetReset
        | AuditAction::TopicConsumerOffsetSkip
        | AuditAction::ConsumerDelete
        | AuditAction::BrokerConfigUpdate
        | AuditAction::MessageResend
        | AuditAction::MessageDlqResend
        | AuditAction::AclUserCreate
        | AuditAction::AclUserUpdate
        | AuditAction::AclUserDelete
        | AuditAction::AclPolicyCreate
        | AuditAction::AclPolicyUpdate
        | AuditAction::AclPolicyDelete
        | AuditAction::DlqExport => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn webmcp_parses_only_a_single_bounded_tool_identifier() {
        let mut headers = HeaderMap::new();
        assert!(matches!(request_channel(&headers), Ok(RequestChannel::Ui)));

        for tool in ["a", "list_topics_1", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] {
            headers.insert(AGENT_TOOL_HEADER, HeaderValue::from_static(tool));
            assert!(matches!(request_channel(&headers), Ok(RequestChannel::WebMcp { tool: parsed }) if parsed == tool));
        }
        for invalid in [
            "",
            "Bad-Name",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "first,second",
            "first, second",
            " leading",
            "trailing ",
            "two words",
            "1identifier",
            "_identifier",
            "dotted.name",
        ] {
            headers.insert(AGENT_TOOL_HEADER, HeaderValue::from_static(invalid));
            assert!(
                matches!(request_channel(&headers), Err(DashboardError::WebMcpToolHeaderInvalid)),
                "{invalid:?}"
            );
        }
        headers.insert(AGENT_TOOL_HEADER, HeaderValue::from_bytes(b"\xff").unwrap());
        assert!(matches!(
            request_channel(&headers),
            Err(DashboardError::WebMcpToolHeaderInvalid)
        ));
        headers.insert(AGENT_TOOL_HEADER, HeaderValue::from_static("same"));
        headers.append(AGENT_TOOL_HEADER, HeaderValue::from_static("same"));
        assert!(matches!(
            request_channel(&headers),
            Err(DashboardError::WebMcpToolHeaderInvalid)
        ));
    }
}
