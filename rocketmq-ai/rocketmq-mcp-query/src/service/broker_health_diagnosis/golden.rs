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

//! Full MCP broker health reports captured before moving the rules.
//! Keep the inputs and the observation clock fixed, including at thresholds.

use super::evaluate;
use super::fixtures;
use super::BrokerHealthEvidence;
use crate::model::contract::with_observed_at;
use crate::model::diagnosis::DiagnosisReport;
use crate::tools::broker_tools::BackgroundIndexRebuildDiagnostics;
use crate::tools::broker_tools::BackgroundIndexRebuildState;
use crate::tools::broker_tools::BrokerDiagnosticsCoverage;
use crate::tools::broker_tools::BrokerDiagnosticsRow;
use crate::tools::broker_tools::RecoveryDiagnostics;
use crate::tools::executor::NotFoundEntity;
use crate::tools::executor::ToolExecutionError;
use crate::tools::executor::ToolFailure;
use crate::tools::executor::ToolRejection;

fn check_report(case: &str, report: DiagnosisReport) {
    let actual = serde_json::to_string(&report).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/broker_health")
        .join(format!("{case}.json"));
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(actual, expected, "MCP diagnosis changed for {case}");
}

fn check(case: &str, adjust: impl FnOnce(&mut BrokerHealthEvidence)) {
    with_observed_at("2026-10-10T12:00:00.000Z", || {
        let mut evidence = fixtures::evidence();
        adjust(&mut evidence);
        check_report(case, evaluate(&fixtures::args(), evidence, "production-default"));
    });
}

fn master(evidence: &mut BrokerHealthEvidence) -> &mut BrokerDiagnosticsRow {
    &mut evidence.diagnostics.as_mut().unwrap().brokers[0]
}

fn unavailable<T>() -> Result<T, ToolFailure> {
    Err(ToolFailure::Operational(ToolExecutionError::SourceUnavailable(None)))
}

#[test]
fn inventory_and_readiness() {
    check("healthy", |_| {});
    check("master_missing", |e| {
        e.summary = Ok(fixtures::summary(vec![fixtures::instance(1), fixtures::instance(2)]));
    });
    for (case, index) in [("inactive_master", 0), ("inactive_replica", 1)] {
        check(case, |e| {
            e.summary.as_mut().unwrap().brokers[index].broker_active = false
        });
    }
    check("master_not_ready", |e| {
        master(e).readiness.as_mut().unwrap().ready = false
    });
    check("replica_shutting_down", |e| {
        let replica = &mut e.diagnostics.as_mut().unwrap().brokers[1];
        replica.readiness.as_mut().unwrap().shutdown = true;
    });
}

#[test]
fn store_and_recovery() {
    check("store_not_writeable", |e| {
        master(e).store_health.as_mut().unwrap().writeable = false;
    });
    check("store_pressure", |e| {
        master(e).store_health.as_mut().unwrap().transient_store_pool_deficient = true;
    });
    for (case, bytes) in [
        ("dispatch_below_limit", 268_435_455),
        ("dispatch_at_limit", 268_435_456),
    ] {
        check(case, |e| {
            master(e).store_health.as_mut().unwrap().dispatch_behind_bytes = bytes
        });
    }
    check("recovery_failed", |e| {
        master(e).recovery = Some(RecoveryDiagnostics {
            available: true,
            total_duration_millis: Some(1_000),
            phase_count: Some(4),
            failed_phase_count: Some(1),
            fallback_phase_count: Some(0),
            fallback_reason_present: Some(false),
            scanned_bytes: Some(1),
            recovered_messages: Some(1),
            invalid_messages: Some(0),
            truncated_files: Some(0),
            index_files_removed: Some(0),
            index_files_rebuilt: Some(0),
        });
    });
    check("index_rebuild_failed", |e| {
        master(e).background_index_rebuild = Some(BackgroundIndexRebuildDiagnostics {
            state: BackgroundIndexRebuildState::Failed,
            effective_enabled: true,
            gray_mode: false,
            current_safe_offset: 0,
            target_offset: 10,
            backlog_bytes: 10,
            rebuilt_bytes: 0,
            rebuilt_messages: 0,
            failure_count: 3,
            bytes_per_second: 0,
        });
    });
}

#[test]
fn replication_and_configuration() {
    for (case, millis) in [("sync_below_limit", 4_999), ("sync_at_limit", 5_000)] {
        check(case, |e| {
            let store = master(e).store_health.as_mut().unwrap();
            store.ha_pending_request_count = 1;
            store.ha_pending_oldest_wait_millis = millis;
        });
    }
    check("sync_without_diagnostics", |e| {
        e.diagnostics = unavailable();
        let ha = &mut e.ha.as_mut().unwrap().brokers[0];
        ha.pending_group_transfer_request_count = 1;
        ha.pending_group_transfer_oldest_wait_millis = 9_000;
    });
    check("no_replicas", |e| {
        e.summary = Ok(fixtures::summary(vec![fixtures::instance(0)]));
        e.diagnostics = Ok(fixtures::diagnostics(vec![fixtures::diagnosed(0)]));
        e.ha = Ok(fixtures::ha(&[]));
        e.config = Ok(fixtures::config(&[16]));
    });
    check("disconnected_replica", |e| e.ha = Ok(fixtures::ha(&[])));
    check("no_in_sync_replica", |e| e.ha = Ok(fixtures::ha(&[(1, false, 8_192)])));
    check("replica_not_in_sync", |e| {
        e.summary = Ok(fixtures::summary((0..4).map(fixtures::instance).collect()));
        e.ha = Ok(fixtures::ha(&[(1, true, 0), (2, false, 65_536), (3, false, 8_192)]));
    });
    check("config_inconsistent", |e| {
        let config = &mut e.config.as_mut().unwrap().brokers[1];
        config.send_message_thread_pool_nums = Some(8);
        config.pull_message_thread_pool_nums = None;
        config.flush_delay_offset_interval_ms = Some(1_000);
        config.max_client_event_count = Some(50);
    });
}

#[test]
fn coverage_and_ordered_findings() {
    check("summary_unavailable", |e| e.summary = unavailable());
    check("broker_not_found", |e| {
        e.summary = Err(ToolFailure::not_found(NotFoundEntity::Broker));
    });
    check("missing_sources", |e| {
        e.diagnostics = unavailable();
        e.ha = Err(ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 }));
        e.config = Err(ToolFailure::Rejected(ToolRejection::InvalidArguments { _source: None }));
    });
    check("partial_diagnostics", |e| {
        let diagnostics = e.diagnostics.as_mut().unwrap();
        diagnostics.unavailable_brokers = 1;
        diagnostics.brokers.truncate(1);
        diagnostics.brokers[0].coverage = BrokerDiagnosticsCoverage::Partial;
        diagnostics.brokers[0].store_health = None;
        diagnostics.brokers[0].readiness.as_mut().unwrap().active = false;
    });
    check("ordered_findings", |e| {
        e.summary.as_mut().unwrap().brokers[1].broker_active = false;
        let row = master(e);
        row.readiness.as_mut().unwrap().ready = false;
        let store = row.store_health.as_mut().unwrap();
        store.last_flush_error = true;
        store.os_page_cache_busy = true;
        store.dispatch_behind_bytes = 268_435_456;
        store.ha_pending_request_count = 2;
        store.ha_pending_oldest_wait_millis = 5_000;
        let mut ha = fixtures::ha(&[(1, false, 4_096)]);
        ha.brokers[0].pending_group_transfer_request_count = 1;
        ha.brokers[0].pending_group_transfer_oldest_wait_millis = 7_500;
        e.ha = Ok(ha);
        e.config = Ok(fixtures::config(&[16, 8]));
    });
}
