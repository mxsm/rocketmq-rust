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

//! The UI thread owns all admission decisions and the connection's receipts.
//! Nothing in this module reads or edits the operator's form.
mod ledger;

use rocketmq_admin_core::client_adapter::services::consumer::{ScopedConsumerProgressRequest, ScopedMonitoringRequest};
use rocketmq_admin_core::client_adapter::services::topic::ScopedTopicRequest;
use rocketmq_admin_core::diagnostics::Task;
use rocketmq_tui_protocol::limits::USER_INPUT_GRACE;
use rocketmq_tui_protocol::{ClusterName, ErrorCode, Execute, Failure};
use std::time::Duration;
use tokio::time::Instant;

use super::policy::{query_class, CommandClass};
use crate::commands::CommandSpec;
use crate::state::CommandFormState;
pub(crate) use ledger::{Drawn, Ledger, QueryTerminalEvent, Snapshot};

pub(crate) fn failure(code: ErrorCode) -> Failure {
    Failure {
        code,
        retry_after_ms: None,
    }
}

fn retry(code: ErrorCode, remaining: Duration) -> Failure {
    Failure {
        code,
        retry_after_ms: Some(remaining.as_millis().max(1) as u32),
    }
}

/// Animation ticks and progress updates do not extend the keyboard grace period.
pub(crate) fn idle(panel: bool, occupied: bool, last_input: Option<Instant>, now: Instant) -> Result<(), Failure> {
    if panel {
        return Err(retry(ErrorCode::UserBusy, Duration::from_millis(250)));
    }
    if occupied {
        return Err(retry(ErrorCode::Busy, Duration::from_millis(100)));
    }
    if let Some(last) = last_input {
        let elapsed = now.saturating_duration_since(last);
        if elapsed < USER_INPUT_GRACE {
            return Err(retry(ErrorCode::UserBusy, USER_INPUT_GRACE - elapsed));
        }
    }
    Ok(())
}

/// Resolve omitted fields before deduplication. An explicit different cluster
/// can conflict with a known key but can never be used to start a new task.
pub(crate) fn normalize(request: &mut Execute, expected: &str) -> Result<ClusterName, ErrorCode> {
    match request {
        Execute::ClusterList { params, .. } => {
            if let Some(name) = &params.cluster_name {
                return Ok(name.clone());
            }
            let cluster = ClusterName::try_from(expected.to_owned()).map_err(|_| ErrorCode::OutOfScope)?;
            params.cluster_name = Some(cluster.clone());
            Ok(cluster)
        }
        Execute::ConsumerProgress { .. }
        | Execute::TopicRoute { .. }
        | Execute::TopicCluster { .. }
        | Execute::ConsumerStartMonitoring { .. }
        | Execute::Doctor { .. }
        | Execute::DiagnoseLag { .. }
        | Execute::WatchLag { .. }
        | Execute::PlanOffset { .. }
        | Execute::InspectMessage { .. } => {
            ClusterName::try_from(expected.to_owned()).map_err(|_| ErrorCode::OutOfScope)
        }
    }
}

/// Only admitted typed inputs can enter the agent executor. In particular a
/// manual form with an empty group can never initiate an all-group scan.
pub(crate) enum ScopedQuery {
    ClusterList(ClusterName),
    TopicRoute(ScopedTopicRequest),
    TopicCluster(ScopedTopicRequest),
    ConsumerProgress(ScopedConsumerProgressRequest),
    Monitoring(ScopedMonitoringRequest, crate::monitoring::MonitorOptions),
    Diagnostic(Task),
}

pub(crate) fn prepare(
    request: &Execute,
    catalog: &[CommandSpec],
    exposed: &[&str],
    pins: &rocketmq_admin_core::read_client_adapter::DoctorRequest,
) -> Result<(CommandSpec, CommandFormState, ScopedQuery), ErrorCode> {
    let cluster = pins.cluster();
    let (id, required) = match request {
        Execute::ClusterList { .. } => ("cluster.list", CommandClass::DirectRead),
        Execute::TopicRoute { .. } => ("topic.route", CommandClass::DirectRead),
        Execute::TopicCluster { .. } => ("topic.cluster", CommandClass::DirectRead),
        Execute::ConsumerProgress { .. } => ("consumer.progress", CommandClass::DirectRead),
        Execute::ConsumerStartMonitoring { .. } => (crate::monitoring::COMMAND, CommandClass::ApprovalRequired),
        Execute::Doctor { .. } => ("doctor", CommandClass::DirectRead),
        Execute::DiagnoseLag { .. } => ("diagnose.lag", CommandClass::DirectRead),
        Execute::WatchLag { .. } => ("watch.lag", CommandClass::DirectRead),
        Execute::PlanOffset { .. } => ("plan.offset", CommandClass::DirectRead),
        Execute::InspectMessage { .. } => ("inspect.message", CommandClass::DirectRead),
    };
    let spec = catalog.iter().find(|spec| spec.id == id).ok_or(ErrorCode::NotAllowed)?;
    if query_class(spec, exposed) != Some(required) {
        return Err(ErrorCode::NotAllowed);
    }
    let mut form = CommandFormState::for_command(spec);
    let query = match request {
        Execute::ClusterList { params, .. } => {
            let cluster = params.cluster_name.as_ref().ok_or(ErrorCode::OutOfScope)?;
            form.set_value("cluster_name", cluster.as_str().to_owned());
            form.set_value("more_stats", "false".to_owned());
            if form.raw_value("cluster_name") != Some(cluster.as_str()) || form.raw_value("more_stats") != Some("false")
            {
                return Err(ErrorCode::NotAllowed);
            }
            ScopedQuery::ClusterList(cluster.clone())
        }
        Execute::TopicRoute { params, .. } | Execute::TopicCluster { params, .. } => {
            let topic = ScopedTopicRequest::try_new(params.topic()).map_err(|_| ErrorCode::InvalidArgument)?;
            form.set_value("topic", topic.topic().to_owned());
            if form.raw_value("topic") != Some(topic.topic()) {
                return Err(ErrorCode::NotAllowed);
            }
            if matches!(request, Execute::TopicRoute { .. }) {
                ScopedQuery::TopicRoute(topic)
            } else {
                ScopedQuery::TopicCluster(topic)
            }
        }
        Execute::ConsumerProgress { params, .. } => {
            let group = params.consumer_group.as_str();
            let topic = params.topic_name.as_ref().map(|name| name.as_str());
            let progress =
                ScopedConsumerProgressRequest::try_new(group, topic).map_err(|_| ErrorCode::InvalidArgument)?;
            form.set_value("consumer_group", group.to_owned());
            if let Some(topic) = topic {
                form.set_value("topic_name", topic.to_owned());
            }
            form.set_value("show_client_ip", "false".to_owned());
            ScopedQuery::ConsumerProgress(progress)
        }
        Execute::Doctor { .. } => ScopedQuery::Diagnostic(Task::Doctor),
        Execute::PlanOffset { params, .. } => {
            form.set_value("group", params.group().to_owned());
            form.set_value("topic", params.topic().to_owned());
            form.set_value("rewind_to", params.rewind_to().to_owned());
            let task = Task::plan_offset(cluster, params.group(), params.topic(), params.rewind_to())
                .map_err(|_| ErrorCode::InvalidArgument)?;
            ScopedQuery::Diagnostic(task)
        }
        Execute::InspectMessage { params, .. } => {
            use rocketmq_admin_core::read_client_adapter::inspect::Lookup;
            use rocketmq_tui_protocol::MessageLookup;
            let (field, lookup) = match params.lookup() {
                MessageLookup::Key(v) => ("key", Lookup::Key(v.into())),
                MessageLookup::UniqueId(v) => ("unique_id", Lookup::UniqueId(v.into())),
                MessageLookup::PhysicalId(v) => ("physical_id", Lookup::PhysicalId(v.into())),
            };
            let task = Task::inspect_message(
                pins,
                params.topic(),
                lookup,
                params.group().map(str::to_owned),
                Duration::from_secs(params.since_seconds()),
            )
            .map_err(|_| ErrorCode::InvalidArgument)?;
            // The scoped task owns the identifier. Never echo it in the UI form.
            form.set_value(field, "masked".into());
            form.set_value("topic", params.topic().into());
            if let Some(group) = params.group() {
                form.set_value("group", group.into());
            }
            form.set_value("since_seconds", params.since_seconds().to_string());
            ScopedQuery::Diagnostic(task)
        }
        Execute::DiagnoseLag { params, .. } => {
            form.set_value("group", params.group().to_owned());
            form.set_value("topic", params.topic().to_owned());
            form.set_value("interval_seconds", params.interval_seconds().to_string());
            let task = Task::diagnose_lag(
                cluster,
                params.group(),
                params.topic(),
                Duration::from_secs(params.interval_seconds()),
            )
            .map_err(|_| ErrorCode::InvalidArgument)?;
            ScopedQuery::Diagnostic(task)
        }
        Execute::WatchLag { params, .. } => {
            form.set_value("group", params.group().to_owned());
            form.set_value("topic", params.topic().to_owned());
            form.set_value("interval_seconds", params.interval_seconds().to_string());
            form.set_value("rounds", params.rounds().to_string());
            let task = Task::watch_lag(
                cluster,
                params.group(),
                params.topic(),
                params.rounds(),
                Duration::from_secs(params.interval_seconds()),
            )
            .map_err(|_| ErrorCode::InvalidArgument)?;
            ScopedQuery::Diagnostic(task)
        }
        Execute::ConsumerStartMonitoring { params, .. } => {
            let options = crate::monitoring::MonitorOptions {
                rounds: params.round_count(),
                interval_millis: params.round_interval_millis(),
                max_events: params.max_events(),
                lag: true,
                running_info: false,
            };
            let request = ScopedMonitoringRequest::try_new(options.rounds, options.interval_millis, options.max_events)
                .map_err(|_| ErrorCode::InvalidArgument)?;
            form.set_value("round_count", options.rounds.to_string());
            form.set_value("round_interval_millis", options.interval_millis.to_string());
            form.set_value("max_events", options.max_events.to_string());
            form.set_value("include_undone_msgs", options.lag.to_string());
            form.set_value("include_running_info", options.running_info.to_string());
            ScopedQuery::Monitoring(request, options)
        }
    };
    if !form.validate_for(spec) || spec.expected_confirmation(&form).is_some() {
        return Err(ErrorCode::NotAllowed);
    }
    Ok((spec.clone(), form, query))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_real_input_starts_the_three_second_grace_period() {
        let last = Instant::now();
        assert_eq!(idle(false, false, None, last), Ok(()));
        assert_eq!(
            idle(false, false, Some(last), last + Duration::from_millis(2999)),
            Err(Failure {
                code: ErrorCode::UserBusy,
                retry_after_ms: Some(1)
            })
        );
        let ready = last + USER_INPUT_GRACE;
        assert_eq!(idle(false, false, Some(last), ready), Ok(()));
        assert_eq!(
            idle(true, false, Some(last), ready).unwrap_err().code,
            ErrorCode::UserBusy
        );
        assert_eq!(idle(false, true, Some(last), ready).unwrap_err().code, ErrorCode::Busy);
    }
}
