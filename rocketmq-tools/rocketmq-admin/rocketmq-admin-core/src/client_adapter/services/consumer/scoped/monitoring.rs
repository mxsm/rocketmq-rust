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

//! Each round takes one fresh snapshot and reads subscription groups only
//! from its pinned masters. No cluster-wide topic list or client lookups.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientRuntime, ConsumerAdmin as _, DefaultMQAdminExt};
use rocketmq_error::Result as CanonicalResult;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::super::{current_time_millis, ConsumerService, MonitoringEvent, MonitoringResult};
use super::{
    read_verified_progress, scoped_session, verified_discovery, ScopedConsumerProgressRequest,
    ScopedConsumerProgressRow,
};
use crate::client_adapter::services::cluster::out_of_scope;
use crate::client_adapter::services::error_view::is_permission_denied;
use crate::client_adapter::services::errors::{admin_operation_failed, admin_validation_failed, broker_response_code};
use crate::client_adapter::services::stable_error_code;
use crate::core::security::AdminCredentials;
use crate::read_client_adapter::DoctorRequest;
use crate::IntoCanonicalError;

/// A bounded, lag-only scan. Its network targets come exclusively from the
/// approved environment. The caller owns the deadline including RPCs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopedMonitoringRequest {
    round_count: u32,
    interval: Duration,
    max_events: usize,
}

impl ScopedMonitoringRequest {
    /// Validate the schedule before opening a session.
    ///
    /// # Errors
    /// Requires 1–10 rounds, 1–60 seconds per interval, at most 120 seconds
    /// of total waiting, and space for 1–256 retained events.
    pub fn try_new(round_count: u32, round_interval_millis: u64, max_events: usize) -> CanonicalResult<Self> {
        if !(1..=10).contains(&round_count) {
            return Err(admin_validation_failed("round_count", "expected 1 to 10 rounds"));
        }
        if !(1_000..=60_000).contains(&round_interval_millis)
            || u64::from(round_count - 1) * round_interval_millis > 120_000
        {
            return Err(admin_validation_failed(
                "round_interval_millis",
                "invalid monitoring schedule",
            ));
        }
        if !(1..=256).contains(&max_events) {
            return Err(admin_validation_failed("max_events", "expected 1 to 256 events"));
        }
        Ok(Self {
            round_count,
            interval: Duration::from_millis(round_interval_millis),
            max_events,
        })
    }
}

impl ConsumerService {
    /// Sample all groups found on the approved masters, once per group per round.
    /// Reports a cumulative snapshot after every completed round, even after
    /// the retention limit. Counters include all samples and errors.
    ///
    /// # Errors
    /// Aborts on scope drift, incomplete discovery, authorization failures,
    /// a failed verified transport or a rejected progress update. Other group read
    /// failures are counted and reported without remote error details.
    pub async fn start_scoped_monitoring(
        request: ScopedMonitoringRequest,
        scope: &DoctorRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
        progress: impl FnMut(&MonitoringResult) -> CanonicalResult<()>,
    ) -> CanonicalResult<MonitoringResult> {
        let mut admin = scoped_session(scope, credentials, client_runtime).await?;
        let result = request.run(&admin, scope, progress, tokio::time::sleep).await;
        admin.shutdown().await;
        result
    }
}

async fn groups(admin: &DefaultMQAdminExt, scope: &DoctorRequest) -> CanonicalResult<BTreeSet<CheetahString>> {
    let mut groups = BTreeSet::new();
    for address in scope.pins().values() {
        let table = admin
            .get_all_subscription_group(address.as_str().into(), 5_000)
            .await
            .map_err(IntoCanonicalError::into_canonical_error)?;
        for (name, config) in table.subscription_group_table {
            if config.group_name() != &name || validate_subscription_group_name(&name).is_err() {
                return Err(out_of_scope());
            }
            groups.insert(name);
        }
    }
    Ok(groups)
}

impl ScopedMonitoringRequest {
    fn retain(self, result: &mut MonitoringResult, event: impl FnOnce() -> MonitoringEvent) {
        if result.events.len() < self.max_events {
            result.events.push(event());
        } else {
            result.truncated = true;
        }
    }

    async fn run<F: std::future::Future<Output = ()>>(
        self,
        admin: &DefaultMQAdminExt,
        scope: &DoctorRequest,
        mut progress: impl FnMut(&MonitoringResult) -> CanonicalResult<()>,
        mut wait: impl FnMut(Duration) -> F,
    ) -> CanonicalResult<MonitoringResult> {
        let mut result = MonitoringResult {
            events: Vec::with_capacity(self.max_events),
            rounds_completed: 0,
            groups_scanned: 0,
            error_count: 0,
            truncated: false,
        };
        for round in 1..=self.round_count {
            let started = Instant::now();
            let discovery = verified_discovery(admin, scope).await?;
            let before = result.events.len();
            self.retain(&mut result, || MonitoringEvent::BeginRound {
                round,
                timestamp_millis: current_time_millis(),
            });
            for consumer_group in groups(admin, scope).await? {
                result.groups_scanned += 1;
                let request = ScopedConsumerProgressRequest {
                    consumer_group,
                    topic_name: None,
                };
                let sample = match read_verified_progress(admin, scope, &discovery, &request).await {
                    Err(error) if stop_on_read_failure(&error) => return Err(error),
                    result => result.and_then(lag_by_topic),
                };
                match sample {
                    Ok(topics) => {
                        for (topic, lag) in topics {
                            self.retain(&mut result, || MonitoringEvent::UndoneMsgs {
                                round,
                                consumer_group: request.consumer_group.to_string(),
                                topic: topic.to_string(),
                                undone_msgs_total: lag.total,
                                undone_msgs_single_mq: lag.max,
                                undone_msgs_delay_time_millis: None,
                            });
                        }
                    }
                    Err(error) => {
                        result.error_count += 1;
                        self.retain(&mut result, || MonitoringEvent::Error {
                            round,
                            consumer_group: Some(request.consumer_group.to_string()),
                            operation: "examineConsumeStats".into(),
                            error: stable_error_code(&error),
                        });
                    }
                }
            }
            let end = MonitoringEvent::EndRound {
                round,
                elapsed_millis: started.elapsed().as_millis() as u64,
                groups_scanned: result.groups_scanned,
                events_emitted: result.events.len() - before,
            };
            self.retain(&mut result, || end);
            result.rounds_completed = round;
            progress(&result)?;
            if round < self.round_count {
                wait(self.interval).await;
            }
        }
        Ok(result)
    }
}

fn stop_on_read_failure(error: &rocketmq_error::Error) -> bool {
    // OUT_OF_SCOPE is a typed permission denial. As in scoped cluster reads,
    // require evidence of a reply before counting an error over verified TLS.
    is_permission_denied(error)
        || (crate::admin_transport::verified_tls_required()
            && broker_response_code(error).is_none()
            && error.code() != rocketmq_error::CORE_SERIALIZATION_FAILED.code())
}

#[derive(Default)]
struct Lag {
    total: i64,
    max: i64,
}

fn lag_by_topic(rows: Vec<ScopedConsumerProgressRow>) -> CanonicalResult<BTreeMap<CheetahString, Lag>> {
    // The event has no missing or overflow representation. An incomplete
    // sample must be counted as an error to keep the reported totals exact.
    let incomplete = || admin_operation_failed("examineConsumeStats", "incomplete lag sample");
    let mut topics = BTreeMap::<_, Lag>::new();
    for row in rows {
        let lag = row.diff().ok_or_else(incomplete)?.max(0);
        let topic = topics.entry(row.topic).or_default();
        topic.total = topic.total.checked_add(lag).ok_or_else(incomplete)?;
        topic.max = topic.max.max(lag);
    }
    Ok(topics)
}

#[cfg(test)]
mod tests;
