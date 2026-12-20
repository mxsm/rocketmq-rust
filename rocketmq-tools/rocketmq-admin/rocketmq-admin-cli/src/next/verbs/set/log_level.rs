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

//! The Broker owns the timer. A confirmed request may issue one temporary
//! filter update. It never writes a permanent setting or retries a timeout.

mod output;

use std::path::Path;
use std::sync::Arc;

use rocketmq_admin_core::core::broker::{BrokerLogLevel, is_logical_broker_name};
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::core::supervised_operation::{
    BrokerLogFilterOverride, MAX_LOG_FILTER_TTL_SECONDS, MIN_LOG_FILTER_TTL_SECONDS,
};
use rocketmq_admin_core::mutation_client_adapter::{LogLevelError, LogLevelState};
use rocketmq_admin_core::named_context::{ContextOpenError, NamedContext};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_runtime::RuntimeConfig;

use super::{Digest, Error, Object, Set, confirm, ops, with_change_client, with_preview_client};
use crate::next::ops::{Outcome, writer::Recorded};
use crate::next::plan::{LogLevelAction, RecordedPlan};
use crate::next::query::context_error;
use crate::next::verbs::{change, lab, wait};

const SIGNING: &str = "Provide an AccessKey and its secret through the registered context's credential references.";
const CHANGED: &str = "The Broker or its log filter changed. Preview the log level again.";
const ACTIVE: &str = "A temporary log filter is active. Wait for the Broker to restore it before trying again.";
const UNSUPPORTED: &str =
    "This Broker does not advertise temporary log filters. There is no expiring legacy equivalent.";
const RELOAD: &str = "Enable logging.reload.enabled on the Broker to allow temporary log filters.";
const AUTHENTICATION: &str = "Enable authentication on the Broker before changing a log level.";
const AUTHORIZATION: &str = "Enable authorization on the Broker before changing a log level.";
const DENIED: &str =
    "The Broker denied the signed request. Check the AccessKey, signature and permission for the requested operation.";
const DURATION: &str = "Use --for with whole seconds or minutes from 60s to 15m.";
const USAGE: &str = "Use set broker/NAME log-level=info|debug --logger MODULE --for DURATION by itself.";

struct Change<'a> {
    broker: &'a str,
    requested: BrokerLogFilterOverride,
}

fn parse(options: &Set) -> Result<Change<'_>, Error> {
    let (Object::Broker { name, id: None }, [field], Some(logger), Some(duration)) = (
        options.address.object(),
        options.fields.as_slice(),
        options.logger.as_deref(),
        options.duration.as_deref(),
    ) else {
        return Err(Error::Usage(USAGE));
    };
    if !is_logical_broker_name(name)
        || options.address.has_facet()
        || options.topic.is_some()
        || options.review.is_some()
        || !options.brokers.is_empty()
    {
        return Err(Error::Usage(USAGE));
    }
    let level = match field.as_str() {
        "log-level=debug" => BrokerLogLevel::Debug,
        "log-level=info" => BrokerLogLevel::Info,
        _ => return Err(Error::Usage(USAGE)),
    };
    let seconds = wait::duration(duration)
        .ok()
        .and_then(|d| u32::try_from(d.as_secs()).ok())
        .filter(|n| (MIN_LOG_FILTER_TTL_SECONDS..=MAX_LOG_FILTER_TTL_SECONDS).contains(n))
        .ok_or(Error::Usage(DURATION))?;
    let requested = BrokerLogFilterOverride::try_new(logger, level, seconds).map_err(|_| {
        Error::Usage(
            "Use --logger with an allowed lower-case rocketmq_broker:: module. Protected modules are excluded.",
        )
    })?;
    Ok(Change {
        broker: name,
        requested,
    })
}

struct Review {
    state: LogLevelState,
    credentials: Option<AdminCredentials>,
    plan: RecordedPlan,
}

impl Review {
    fn blocker(&self) -> Option<Error> {
        let state = &self.state;
        if state.supported.is_none() {
            return Some(Error::Usage(UNSUPPORTED));
        }
        if state.active {
            return Some(Error::Usage(ACTIVE));
        }
        match (state.authentication, state.authorization) {
            (Some(false), Some(false)) => Some(Error::Permission(
                "Enable both authentication and authorization on the Broker and use a signed AccessKey.",
            )),
            (Some(false), _) => Some(Error::Permission(AUTHENTICATION)),
            (_, Some(false)) => Some(Error::Permission(AUTHORIZATION)),
            (Some(true), Some(true)) if self.credentials.is_none() => Some(Error::Permission(SIGNING)),
            (Some(true), Some(true)) if state.supported == Some(false) => Some(Error::Permission(RELOAD)),
            (Some(true), Some(true)) => None,
            _ => Some(Error::Permission(
                "Cannot verify both authentication and authorization on the Broker.",
            )),
        }
    }

    fn require_allowed(&self) -> Result<(), Error> {
        self.blocker().map_or(Ok(()), Err)
    }
}

fn problem(error: LogLevelError) -> Error {
    match error {
        LogLevelError::Invalid => Error::Usage(USAGE),
        LogLevelError::InventoryChanged => Error::InventoryChanged,
        LogLevelError::Denied => Error::Permission(DENIED),
        LogLevelError::Unavailable => Error::Unavailable("Could not read the Broker's log control state."),
        LogLevelError::Changed => Error::Usage(CHANGED),
        LogLevelError::Active => Error::Usage(ACTIVE),
        LogLevelError::AuthenticationDisabled => Error::Permission(AUTHENTICATION),
        LogLevelError::AuthorizationDisabled => Error::Permission(AUTHORIZATION),
        LogLevelError::Unsupported => Error::Usage(UNSUPPORTED),
        LogLevelError::ReloadDisabled => Error::Permission(RELOAD),
        LogLevelError::Rejected => Error::Unavailable("The Broker rejected the temporary log filter."),
        LogLevelError::Unknown => {
            Error::Unavailable("The write outcome is unknown. Inspect the Broker before retrying.")
        }
        LogLevelError::Unverified => Error::Unavailable(
            "The Broker acknowledged the write but its operation, filter or expiry could not be verified.",
        ),
    }
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Live(&'a NamedContext),
    Local(&'a lab::Session),
}

impl<'a> Target<'a> {
    fn context(self) -> &'a NamedContext {
        match self {
            Self::Live(context) => context,
            Self::Local(session) => session.context(),
        }
    }
}

impl Change<'_> {
    async fn observe(&self, client: Arc<ClientRuntime>, target: Target<'_>) -> Result<Review, Error> {
        let context = target.context();
        let (mut reader, credentials) = match target {
            Target::Live(context) => Box::pin(context.open(client)).await.map_err(|e| match e {
                ContextOpenError::MissingCredential => Error::Permission(SIGNING),
                _ => context_error(e),
            })?,
            Target::Local(session) => Box::pin(session.signed_reader(client)).await?,
        };
        let read = Box::pin(reader.review_log_level(context.request(), self.broker, &self.requested)).await;
        Box::pin(reader.shutdown()).await;
        let state = read.map_err(|error| match error {
            LogLevelError::Denied if credentials.is_none() => Error::Permission(SIGNING),
            other => problem(other),
        })?;
        let action = LogLevelAction {
            broker: self.broker.into(),
            logger: self.requested.logger().into(),
            current: state.current,
            level: self.requested.level(),
            ttl_seconds: self.requested.ttl_seconds(),
            identity: Digest::of(&(&state.identity, context.requires_tls()))?.full().into(),
        };
        let plan = RecordedPlan::log_level(context, action)?;
        Ok(Review {
            state,
            credentials,
            plan,
        })
    }

    async fn apply(
        &self,
        client: Arc<ClientRuntime>,
        target: Target<'_>,
        options: &Set,
        path: &Path,
        approved: &Review,
    ) -> Result<Recorded<Execution>, Error> {
        let context = target.context();
        let fresh = self.observe(client.clone(), target).await?;
        fresh.require_allowed()?;
        if fresh.plan.digest() != approved.plan.digest() || fresh.credentials != approved.credentials {
            return Err(Error::Usage(CHANGED));
        }
        let lane = client.service_context().storage_io();
        let result = options
            .annotation
            .record_log_level(lane, path, fresh.plan, |_| async {
                // The local eight-digit receipt is not a globally unique Broker holder.
                let holder = uuid::Uuid::new_v4().simple().to_string();
                let builder = change::builder(client.clone(), context, fresh.credentials)
                    .instance_name(format!("log-level-{holder}"))
                    .admin_group(format!("log-level-{holder}"));
                let answer = match Box::pin(builder.build_and_start()).await {
                    Ok(mut session) => {
                        let result = Box::pin(session.apply_log_level(
                            context.request(),
                            self.broker,
                            &self.requested,
                            &fresh.state,
                            &holder,
                        ))
                        .await;
                        Box::pin(session.shutdown()).await;
                        result
                    }
                    Err(_) => Err(LogLevelError::Unavailable),
                };
                let execution = Execution::from(answer);
                (execution.outcome, execution.expiry, execution)
            })
            .await?;
        Ok(result)
    }
}

struct Execution {
    outcome: Outcome,
    expiry: Option<u64>,
    error: Option<Error>,
}

impl From<Result<u64, LogLevelError>> for Execution {
    fn from(result: Result<u64, LogLevelError>) -> Self {
        let outcome = match &result {
            Ok(_) => Outcome::Verified,
            Err(LogLevelError::Unknown | LogLevelError::Unverified) => Outcome::Unknown,
            Err(LogLevelError::Denied | LogLevelError::Rejected) => Outcome::Failed,
            Err(_) => Outcome::NotAttempted,
        };
        let (expiry, error) = match result {
            Ok(expiry) => (Some(expiry), None),
            Err(error) => (None, Some(problem(error))),
        };
        Self { outcome, expiry, error }
    }
}

pub(super) fn rehearse(
    options: &Set,
    runtime: RuntimeConfig,
    source: &NamedContext,
    broker: String,
) -> Result<i32, Error> {
    let requested = parse(options)?.requested;
    if options.max_calls < 11 {
        return Err(Error::Budget);
    }
    // A lab gets its own signed account and clean baseline. No source ACL
    // material or active production override enters the local process.
    let session = lab::Session::start(runtime.clone(), source, broker, &[], None, options.max_calls, true)?;
    let target = Target::Local(&session);
    let change = Change {
        broker: lab::BROKER,
        requested,
    };
    let read = || {
        with_preview_client(runtime.clone(), |client| change.observe(client, target))
            .map_err(|_| Error::Unavailable("Could not inspect the local logger."))?
    };
    let review = read()?;
    review.require_allowed()?;
    let (record, clean) = with_change_client(runtime.clone(), |client| {
        change.apply(client, target, options, session.file(), &review)
    })
    .map_err(|_| Error::Unavailable("Could not run the local log-level change."))?;
    let record = record?;
    if let Some(error) = record.output.error {
        return Err(error);
    }
    let after = read()?;
    if !clean
        || !record.saved
        || record.output.outcome != Outcome::Verified
        || !after.state.active
        || after.state.current != Some(change.requested.level())
        || record
            .output
            .expiry
            .is_none_or(|end| end <= chrono::Utc::now().timestamp_millis() as u64)
    {
        return Err(Error::Unavailable("The temporary local log filter did not verify."));
    }
    session.report(
        options.output,
        &options.address.object().to_string(),
        None,
        serde_json::json!({
            "before":{"log-level":review.state.current.map(|v|v.as_filter_value())},
            "after":{"log-level":after.state.current.map(|v|v.as_filter_value())},
            "logger":change.requested.logger(),"ttlSeconds":change.requested.ttl_seconds()
        }),
    )
}

pub(super) fn run(options: &Set, runtime: RuntimeConfig) -> Result<i32, Error> {
    let change = parse(options)?;
    let interactive = options.validate_confirmation()?;
    // One inventory and one runtime read per observation. Apply adds a
    // post-confirmation review, the final check, one write and one read-back.
    if options.max_calls < if options.apply { 8 } else { 2 } {
        return Err(Error::Budget);
    }
    let registered = || {
        change::registered(
            &options.address,
            options.context.clone(),
            options.context_file.clone(),
            options.cluster.clone(),
        )
    };
    let context = registered()?;
    if context.request().master_address(change.broker).is_none() {
        return Err(Error::InventoryChanged);
    }
    let review = with_preview_client(runtime.clone(), |client| change.observe(client, Target::Live(&context)))
        .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
    let preview = output::Preview::new(&change, &review, &context);
    if !options.apply {
        return preview.render(options.output);
    }
    review.require_allowed()?;
    if let Some(prefix) = &options.expect {
        Digest::check_review(review.plan.digest(), prefix)?;
    }
    if interactive && !confirm(&preview, change.broker) {
        return preview.cancelled(options.output);
    }
    let path = ops::write_path(&context, options.context_file.as_deref())?;
    let current = registered()?;
    if !review.plan.matches(&current) {
        return Err(Error::Usage(CHANGED));
    }
    let (record, clean) = with_change_client(runtime, |client| {
        change.apply(client, Target::Live(&current), options, &path, &review)
    })
    .map_err(|_| Error::Unavailable("The change runtime could not start."))?;
    preview.applied(options.output, record?, clean)
}
