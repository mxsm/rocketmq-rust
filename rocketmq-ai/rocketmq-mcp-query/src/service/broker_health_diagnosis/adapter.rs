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

//! Project MCP responses into owned measurements after the snapshot is complete.

use rocketmq_admin_core::core::broker::{BrokerReadinessDiagnostics, StoreHealthDiagnostics, SyncFlushDiagnostics};
use rocketmq_admin_core::core::diagnosis::broker::{Config, Diagnostics, Evidence, Instance};
use rocketmq_admin_core::core::diagnosis::health::Rows;
use rocketmq_admin_core::core::diagnosis::{BrokerCoverage, GapReason};
use rocketmq_admin_core::core::infrastructure_observation::{
    BrokerHaObservation, HaConnectionObservation, LogicalBrokerInstance,
};

use super::BrokerHealthEvidence;
use crate::service::diagnosis_collector::gap_reason;
use crate::tools::broker_tools::{BackgroundIndexRebuildState, BrokerDiagnosticsOutput, BrokerDiagnosticsRow};
use crate::tools::executor::NotFoundEntity;
use crate::tools::infrastructure_tools::GetHaStatusOutput;

impl From<BrokerHealthEvidence> for Evidence {
    fn from(source: BrokerHealthEvidence) -> Self {
        let summary = match source.summary {
            Ok(summary) => Rows::complete(
                summary
                    .brokers
                    .into_iter()
                    .map(|row| Instance {
                        broker_id: row.broker_id,
                        broker_active: Some(row.broker_active),
                    })
                    .collect(),
            ),
            Err(error) => {
                // Several MCP entities share the untyped missing-object reason.
                // Only a confirmed missing Broker proves this target is absent.
                let reason = match gap_reason(&error) {
                    GapReason::ObjectMissing(None) if error.not_found_entity() != Some(NotFoundEntity::Broker) => {
                        GapReason::Unreachable
                    }
                    reason => reason,
                };
                Rows::missing(reason)
            }
        };
        Self {
            summary,
            diagnostics: match source.diagnostics {
                Ok(output) => output.into(),
                Err(error) => Rows::missing(gap_reason(&error)),
            },
            ha: match source.ha {
                Ok(output) => output.into(),
                Err(error) => Rows::missing(gap_reason(&error)),
            },
            config: match source.config {
                Ok(output) => Rows::complete(
                    output
                        .brokers
                        .into_iter()
                        .map(|row| Config {
                            broker_id: row.broker_id,
                            send_message_thread_pool_nums: row.send_message_thread_pool_nums,
                            pull_message_thread_pool_nums: row.pull_message_thread_pool_nums,
                            flush_delay_offset_interval_ms: row.flush_delay_offset_interval_ms,
                            max_client_event_count: row.max_client_event_count,
                        })
                        .collect(),
                ),
                Err(error) => Rows::missing(gap_reason(&error)),
            },
        }
    }
}

impl From<BrokerDiagnosticsOutput> for Rows<Diagnostics> {
    fn from(output: BrokerDiagnosticsOutput) -> Self {
        // Partial rows still count as answers. Each rule can use the fields
        // it received independently of fields missing on the same instance.
        let answered = output.brokers.len();
        let unavailable = output.unavailable_brokers;
        let coverage = BrokerCoverage::new(
            answered.checked_add(unavailable),
            answered,
            (unavailable > 0).then_some((output.broker_name.as_str(), GapReason::Unreachable)),
        );
        Self {
            rows: output.brokers.into_iter().map(Diagnostics::from).collect(),
            coverage,
            gap: None,
        }
    }
}

impl From<BrokerDiagnosticsRow> for Diagnostics {
    fn from(row: BrokerDiagnosticsRow) -> Self {
        use BackgroundIndexRebuildState::*;

        Self {
            broker_id: row.broker_id,
            readiness: row.readiness.map(|status| BrokerReadinessDiagnostics {
                ready: status.ready,
                active: status.active,
                shutdown: status.shutdown,
                registration_accepting: status.registration_accepting,
                registration_configured: status.registration_configured,
            }),
            store_health: row.store_health.map(|store| StoreHealthDiagnostics {
                writeable: store.writeable,
                last_flush_error: store.last_flush_error,
                os_page_cache_busy: store.os_page_cache_busy,
                transient_store_pool_deficient: store.transient_store_pool_deficient,
                dispatch_behind_bytes: store.dispatch_behind_bytes,
                shutdown: store.shutdown,
                ha_pending_request_count: store.ha_pending_request_count,
                ha_pending_oldest_wait_millis: store.ha_pending_oldest_wait_millis,
                sync_flush: SyncFlushDiagnostics {
                    queue_depth: store.sync_flush.queue_depth,
                    timeout_total: store.sync_flush.timeout_total,
                    oldest_wait_millis: store.sync_flush.oldest_wait_millis,
                },
            }),
            failed_phase_count: row.recovery.and_then(|recovery| recovery.failed_phase_count),
            index_rebuild_failed: row.background_index_rebuild.and_then(|rebuild| match rebuild.state {
                Unknown => None,
                Failed => Some(true),
                Idle | Running | Paused | Completed | Retrying | Shutdown => Some(false),
            }),
        }
    }
}

impl From<GetHaStatusOutput> for Rows<BrokerHaObservation> {
    fn from(output: GetHaStatusOutput) -> Self {
        Self::complete(
            output
                .brokers
                .into_iter()
                .map(|broker| BrokerHaObservation {
                    broker_name: broker.broker_name,
                    broker_id: broker.broker_id,
                    master_commit_log_max_offset: broker.master_commit_log_max_offset,
                    in_sync_slave_count: broker.in_sync_slave_count,
                    pending_group_transfer_request_count: broker.pending_group_transfer_request_count,
                    pending_group_transfer_oldest_wait_millis: broker.pending_group_transfer_oldest_wait_millis,
                    group_transfer_ack_notify_count: broker.group_transfer_ack_notify_count,
                    connections: broker
                        .connections
                        .into_iter()
                        .map(|connection| HaConnectionObservation {
                            replica: LogicalBrokerInstance {
                                broker_name: connection.replica.broker_name,
                                broker_id: connection.replica.broker_id,
                            },
                            slave_ack_offset: connection.slave_ack_offset,
                            diff: connection.diff,
                            in_sync: connection.in_sync,
                            transferred_bytes_per_second: connection.transferred_bytes_per_second,
                            transfer_from_where: connection.transfer_from_where,
                        })
                        .collect(),
                })
                .collect(),
        )
    }
}
