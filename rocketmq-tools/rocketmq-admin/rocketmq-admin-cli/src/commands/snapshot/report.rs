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

//! Diff aligns only the latest verified observations. Replay has its own
//! measured monotonic start difference, independent of timestamps.
use rocketmq_admin_core::core::consumer_observation::{
    LagBlocker, QueueLagComparison, QueueSample, align_queue_snapshots, compare_queue_samples,
};

use super::{Evidence, Operation, Problem, Report, Status, validate};
use crate::commands::diagnose::{LagOutput, Row, terminal_status};

pub(super) fn diff(before: Evidence, after: Evidence) -> Result<Report, Problem> {
    let [_, first] = before.samples;
    let [_, latest] = after.samples;
    let mismatch = if before.mapping != after.mapping {
        Some("snapshot_mapping")
    } else if before.scope != after.scope {
        Some("snapshot_scope")
    } else if before.routes[1].is_none()
        || before.routes[1] != after.routes[1]
        || !validate::same_layout(&first, &latest)
    {
        Some("snapshot_route")
    } else if before.id == after.id || latest.observed_at_millis <= first.observed_at_millis {
        Some("snapshot_order")
    } else {
        None
    };
    if let Some(reason) = mismatch {
        return Err((Status::Invalid, reason));
    }
    let aligned = align_queue_snapshots(&first, &latest);
    let mut data = LagOutput::compare(&aligned);
    if aligned.allows_deltas() {
        update_deltas(&mut data, &aligned);
    }
    data.window_ids = Some(vec![before.id, after.id]);
    data.time_basis = Some("utc");
    Ok(finish(Operation::SnapshotDiff, data, &first, &latest, &aligned))
}

pub(super) fn replay(window: Evidence) -> Report {
    let [first, latest] = window.samples;
    let pair = compare_queue_samples(&first, &latest);
    let mut data = LagOutput::compare(&pair);
    data.window_ids = Some(vec![window.id]);
    data.time_basis = Some("monotonic");
    finish(Operation::SnapshotReplay, data, &first, &latest, &pair)
}

fn finish(
    op: Operation,
    mut data: LagOutput,
    first: &QueueSample,
    latest: &QueueSample,
    pair: &QueueLagComparison,
) -> Report {
    data.utc_delta_ms =
        Some((i128::from(latest.observed_at_millis) - i128::from(first.observed_at_millis)).to_string());
    let status = terminal_status(latest).unwrap_or_else(|| {
        if data.lag_delta.is_some() {
            Status::Complete
        } else if data.first_total_lag.is_some() && data.total_lag.is_some() {
            Status::SnapshotOnly
        } else {
            Status::Partial
        }
    });
    let evidence = rocketmq_admin_core::diagnostics::lag_report(status, data, Some(first), latest, Some(pair));
    let mut report = Report::diagnostic(op, evidence);
    report.scope.cluster = Some(latest.selection.cluster().into());
    for (reason, warning) in [
        (LagBlocker::MissingRoute, "missing_identity"),
        (LagBlocker::MissingSource, "missing_source"),
        (LagBlocker::UnknownOffset, "unknown_offset"),
    ] {
        if pair.reasons.contains(&reason) {
            report.warnings.push(warning);
        }
    }
    report
}

// Select by absolute offset change across the entire population, with stable
// logical-key ties. Never synthesize a monotonic interval for a file pair.
fn update_deltas(data: &mut LagOutput, pair: &QueueLagComparison) {
    if let (Some(start), Some(end)) = (data.first_total_lag, data.total_lag) {
        let change = end as i128 - start as i128;
        data.lag_delta = Some(change);
        data.change_ratio = (start > 0).then(|| change as f64 / start as f64);
    }
    let mut changes = Vec::new();
    for (key, row) in &pair.rows {
        let Some((a, b)) = row.first.zip(row.latest) else {
            continue;
        };
        let Some((left, right)) = a.lag.zip(b.lag) else {
            continue;
        };
        if left != right {
            changes.push((key, row, i128::from(right) - i128::from(left)));
        }
    }
    changes.sort_by_key(|(_, _, value)| std::cmp::Reverse(value.unsigned_abs()));
    let mut rows: Vec<_> = changes
        .into_iter()
        .take(3)
        .map(|(key, row, _)| Row::new(key, row, None))
        .collect();
    for row in std::mem::take(&mut data.rows) {
        if rows.len() < 3
            && !rows
                .iter()
                .any(|r| r.broker == row.broker && r.queue_id == row.queue_id)
        {
            rows.push(row);
        }
    }
    let delta = |start: Option<u64>, end: Option<u64>| start.zip(end).map(|(a, b)| i128::from(b) - i128::from(a));
    for row in &mut rows {
        row.lag_delta = delta(row.first_lag, row.lag);
        if row.lag_delta.is_some() {
            row.commit_delta = delta(row.first_commit, row.commit);
            row.broker_delta = delta(row.first_broker_offset, row.broker_offset);
        }
    }
    data.omitted_rows = pair.rows.len() - rows.len();
    data.rows = rows;
}
