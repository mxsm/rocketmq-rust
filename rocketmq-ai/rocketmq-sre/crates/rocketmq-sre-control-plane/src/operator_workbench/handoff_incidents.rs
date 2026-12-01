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

use chrono::DateTime;
use chrono::Utc;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::OperationsFinding;
use rocketmq_sre_contracts::ShiftIncidentActivity;
use rocketmq_sre_contracts::ShiftIncidentGroup;
use rocketmq_sre_contracts::TenantId;
use sqlx::PgPool;
use sqlx::Row;
use uuid::Uuid;

use super::report_support::FETCH_LIMIT;
use super::report_support::MAX_SECTION_ITEMS;
use super::report_support::incident_link;
use super::report_support::normalized_owner;
use crate::ControlPlaneRequestFailure;

#[derive(Default)]
pub(super) struct HandoffIncidents {
    pub(super) new: Vec<OperationsFinding>,
    pub(super) unresolved: Vec<OperationsFinding>,
    pub(super) activity: ShiftIncidentActivity,
}

pub(super) async fn handoff_incidents(
    pool: &PgPool,
    tenant: TenantId,
    clusters: &[Uuid],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<HandoffIncidents, ControlPlaneRequestFailure> {
    let rows = sqlx::query(include_str!("handoff_incidents.sql"))
        .bind(tenant.as_uuid())
        .bind(clusters)
        .bind(start)
        .bind(end)
        .bind(FETCH_LIMIT)
        .fetch_all(pool)
        .await?;
    let mut incidents = HandoffIncidents::default();
    for row in rows {
        let (group, findings) = match row.try_get::<&str, _>("section")? {
            "new" => (ShiftIncidentGroup::New, &mut incidents.new),
            "ended" => (ShiftIncidentGroup::Ended, &mut incidents.activity.ended_incidents),
            "unresolved" => (ShiftIncidentGroup::Unresolved, &mut incidents.unresolved),
            "awaiting_acknowledgement" => (
                ShiftIncidentGroup::AwaitingAcknowledgement,
                &mut incidents.activity.awaiting_acknowledgement,
            ),
            _ => return Err(sqlx::Error::Protocol("unexpected handoff incident section".to_owned()).into()),
        };
        if findings.len() == MAX_SECTION_ITEMS {
            incidents.activity.truncated_groups.push(group);
            continue;
        }
        let incident_id = IncidentId::from_uuid(row.try_get("id")?);
        let status: &str = row.try_get("status")?;
        let ack_due: DateTime<Utc> = row.try_get("sla_ack_due_at")?;
        let resolve_due: DateTime<Utc> = row.try_get("sla_resolve_due_at")?;
        findings.push(OperationsFinding {
            category: "incident".to_owned(),
            severity: row
                .try_get::<Option<String>, _>("severity")?
                .unwrap_or_else(|| "info".to_owned()),
            title: row.try_get("title")?,
            cluster_id: ClusterId::from_uuid(row.try_get("cluster_id")?),
            incident_id: Some(incident_id),
            resource: row.try_get("resource")?,
            detail: format!(
                "status={status}; ack_due={}; resolve_due={}",
                ack_due.to_rfc3339(),
                resolve_due.to_rfc3339()
            ),
            suggested_owner: normalized_owner(row.try_get("owner_name")?),
            observed_at: row.try_get("observed_at")?,
            deep_link: incident_link(incident_id),
        });
    }
    Ok(incidents)
}
