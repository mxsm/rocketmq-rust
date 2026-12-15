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

//! Stable views for Client SDK errors returned by command services.

use rocketmq_error::Error as CanonicalError;
use rocketmq_error::PublicErrorView;
use rocketmq_error::ViewValueRef;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminErrorView {
    pub code: String,
    pub message: String,
    pub context: Option<String>,
}

impl AdminErrorView {
    pub fn from_error(error: &CanonicalError) -> Self {
        let context = error.context();
        let public = PublicErrorView::try_new(error.descriptor(), context)
            .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
        Self {
            code: public.code().as_str().to_string(),
            message: public.message().to_string(),
            context: render_public_context(&public),
        }
    }

    pub fn stable_message(&self) -> String {
        match &self.context {
            Some(context) => format!("{}: {}", self.message, context),
            None => self.message.clone(),
        }
    }
}

fn render_public_context(view: &PublicErrorView<'_>) -> Option<String> {
    let fields = view
        .fields()
        .filter_map(|field| {
            let value = match field.value() {
                ViewValueRef::Text(value) => value.to_owned(),
                ViewValueRef::I64(value) => value.to_string(),
                ViewValueRef::U64(value) => value.to_string(),
                ViewValueRef::Bool(value) => value.to_string(),
                ViewValueRef::Redacted => return None,
            };
            Some(format!("{}={value}", field.name()))
        })
        .collect::<Vec<_>>();
    (!fields.is_empty()).then(|| fields.join(", "))
}

pub(crate) fn rocketmq_http_status(error: &CanonicalError) -> u16 {
    crate::canonical_http_status(error)
}

pub(crate) fn rocketmq_is_retryable(error: &CanonicalError) -> bool {
    crate::canonical_is_retryable(error)
}

/// Controls how a cluster query reports a denial from every target.
/// This affects the local result only and never grants access.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ClusterReadPolicy {
    /// Keep the original result, including individual failed targets.
    #[default]
    CollectFailures,
    /// Fail the query if every target explicitly denies it. Mixed results
    /// and successful replies with no matching data remain distinguishable.
    FailIfAllDenied,
}

impl ClusterReadPolicy {
    pub(crate) fn check<'a>(
        self,
        outcomes: impl IntoIterator<Item = Option<&'a CanonicalError>>,
    ) -> rocketmq_error::Result<()> {
        if self == Self::FailIfAllDenied {
            let mut outcomes = outcomes.into_iter().peekable();
            if outcomes.peek().is_some() && outcomes.all(|failure| failure.is_some_and(is_permission_denied)) {
                return Err(CanonicalError::new(&rocketmq_error::AUTH_PERMISSION_DENIED));
            }
        }
        Ok(())
    }
}

/// Recognizes a denied admin request even when a command service has wrapped
/// the SDK error. Never interpret broker-provided remarks as status codes.
pub fn is_permission_denied(error: &CanonicalError) -> bool {
    use rocketmq_client_rust::MQClientException;
    use rocketmq_protocol::code::response_code::ResponseCode;
    use std::error::Error;

    let mut current: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(cause) = current {
        if let Some(err) = cause.downcast_ref::<CanonicalError>() {
            if err.code() == rocketmq_error::AUTH_PERMISSION_DENIED.code()
                || super::errors::broker_response_code(err) == Some(ResponseCode::NoPermission.to_i32())
            {
                return true;
            }
        }
        if cause
            .downcast_ref::<MQClientException>()
            .is_some_and(|err| err.response_code() == ResponseCode::NoPermission.to_i32())
        {
            return true;
        }
        current = cause.source();
    }
    false
}

pub fn stable_error_code(error: &CanonicalError) -> String {
    AdminErrorView::from_error(error).code
}

pub fn stable_error_message(error: &CanonicalError) -> String {
    AdminErrorView::from_error(error).stable_message()
}

#[cfg(test)]
mod tests {
    use super::AdminErrorView;

    #[test]
    fn topic_route_denials_preserve_the_cli_projection_and_distinguish_missing_topics() {
        use super::super::errors;
        use rocketmq_client_rust::{ClientError, MQClientException};
        use rocketmq_error::{CliErrorView, CliVerbosity};

        let original = errors::topic_route_not_found("sample");
        for cause in errors::permission_tests::denied_responses() {
            let failure = errors::topic_route_lookup_failed(cause);
            assert!(super::is_permission_denied(&failure));
            for mode in [CliVerbosity::Default, CliVerbosity::Verbose] {
                let expected = CliErrorView::from_error(&original).output(mode);
                let actual = CliErrorView::from_error(&failure).output(mode);
                assert_eq!(actual.exit_code(), expected.exit_code());
                assert_eq!(actual.stderr(), expected.stderr());
            }
        }
        let missing = ClientError::from(MQClientException::new_with_code(17, "NoPermission 16"));
        assert!(!super::is_permission_denied(&errors::topic_route_lookup_failed(
            missing
        )));
    }

    #[test]
    fn cluster_read_policy_rejects_only_nonempty_uniform_permission_denials() {
        use super::super::errors;
        use super::ClusterReadPolicy;

        let denied = errors::broker_response_failed("read", 16);
        let other = errors::broker_response_failed("read", 17);
        let strict = ClusterReadPolicy::FailIfAllDenied;
        assert!(strict.check([]).is_ok());
        assert!(strict.check([None, Some(&denied)]).is_ok());
        assert!(strict.check([Some(&denied), Some(&other)]).is_ok());
        assert!(ClusterReadPolicy::default().check([Some(&denied)]).is_ok());
        let failure = strict.check([Some(&denied), Some(&denied)]).unwrap_err();
        assert!(super::is_permission_denied(&failure));
    }

    #[test]
    fn acl_denial_uses_typed_codes_even_when_a_service_wraps_the_failure() {
        use crate::client_adapter::services::errors;
        use rocketmq_client_rust::{ClientError, MQClientException};

        for denied in errors::permission_tests::denied_responses() {
            assert!(super::is_permission_denied(&errors::broker_operation_failed_by(
                "query", denied
            )));
        }
        let denied = ClientError::from(MQClientException::new_with_code(16, "private remark"));
        assert!(super::is_permission_denied(&denied.into_error()));
        assert!(super::is_permission_denied(&errors::broker_response_failed(
            "query", 16
        )));
        let other = ClientError::from(MQClientException::new_with_code(206, "NoPermission 16"));
        assert!(!super::is_permission_denied(&errors::broker_operation_failed_by(
            "query", other
        )));
    }

    #[test]
    fn admin_error_view_uses_stable_code_and_redacted_context() {
        let error = crate::client_adapter::services::errors::storage_read_failed("admin-test");
        let view = AdminErrorView::from_error(&error);

        assert_eq!(view.code, "storage.read.failed");
        assert_eq!(view.message, "Storage read failed");
        assert_eq!(view.context, None);
        assert_eq!(view.stable_message(), "Storage read failed");
    }
}
