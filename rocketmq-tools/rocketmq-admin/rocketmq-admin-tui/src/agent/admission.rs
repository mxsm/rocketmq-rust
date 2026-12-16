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

use rocketmq_tui_protocol::limits::USER_INPUT_GRACE;
use rocketmq_tui_protocol::{ClusterName, ErrorCode, Execute, Failure};
use std::time::Duration;
use tokio::time::Instant;

use super::policy::{query_class, CommandClass};
use crate::commands::CommandSpec;
use crate::state::CommandFormState;
pub(crate) use ledger::{Drawn, Ledger, Outcome, Snapshot};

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
    let Execute::ClusterList { params, .. } = request;
    if let Some(name) = &params.cluster_name {
        return Ok(name.clone());
    }
    let cluster = ClusterName::try_from(expected.to_owned()).map_err(|_| ErrorCode::OutOfScope)?;
    params.cluster_name = Some(cluster.clone());
    Ok(cluster)
}

pub(crate) fn prepare(
    request: &Execute,
    catalog: &[CommandSpec],
    exposed: &[&str],
) -> Result<(CommandSpec, CommandFormState), ErrorCode> {
    let (id, cluster) = match request {
        Execute::ClusterList { params, .. } => (
            "cluster.list",
            params.cluster_name.as_ref().ok_or(ErrorCode::OutOfScope)?,
        ),
    };
    let spec = catalog.iter().find(|spec| spec.id == id).ok_or(ErrorCode::NotAllowed)?;
    if query_class(spec, exposed) != Some(CommandClass::DirectRead) {
        return Err(ErrorCode::NotAllowed);
    }
    let mut form = CommandFormState::for_command(spec);
    form.set_value("cluster_name", cluster.as_str().to_owned());
    form.set_value("more_stats", "false".to_owned());
    if !form.validate_for(spec)
        || form.raw_value("cluster_name") != Some(cluster.as_str())
        || form.raw_value("more_stats") != Some("false")
        || spec.expected_confirmation(&form).is_some()
    {
        return Err(ErrorCode::NotAllowed);
    }
    Ok((spec.clone(), form))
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
