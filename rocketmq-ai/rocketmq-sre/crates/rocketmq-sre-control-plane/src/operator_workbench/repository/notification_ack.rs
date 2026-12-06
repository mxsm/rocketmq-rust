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

use serde::Serialize;

use super::{AppliedOperation, OperatorWorkbenchRepository, ensure_cluster_scope, lock_incident, persist_operation};
use crate::ControlPlaneRequestFailure;
use crate::auth::AuthContext;
use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{ClusterId, CorrelationId, IncidentId};
use sqlx::Row;
use uuid::Uuid;

#[derive(Serialize)]
pub(in crate::operator_workbench) struct NotificationAck {
    delivery_id: Uuid,
    incident_id: IncidentId,
    acknowledged_at: DateTime<Utc>,
    duplicate: bool,
}

impl OperatorWorkbenchRepository {
    pub(in crate::operator_workbench) async fn acknowledge_delivery(
        &self,
        auth: &AuthContext,
        id: Uuid,
        correlation: CorrelationId,
    ) -> Result<NotificationAck, ControlPlaneRequestFailure> {
        let mut tx = self.pool.begin().await?;
        let delivery=sqlx::query("SELECT incident_id,cluster_id FROM notification_outbox WHERE id=$1 AND tenant_id=$2 AND receipt_secret_reference IS NOT NULL")
            .bind(id).bind(auth.tenant_id.as_uuid()).fetch_optional(&mut *tx).await?.ok_or_else(ControlPlaneRequestFailure::not_found)?;
        let incident = IncidentId::from_uuid(delivery.try_get("incident_id")?);
        let cluster = ClusterId::from_uuid(delivery.try_get("cluster_id")?);
        ensure_cluster_scope(auth, cluster)?;
        let source = lock_incident(&mut tx, auth, incident).await?;
        if source.cluster_id != cluster {
            return Err(ControlPlaneRequestFailure::not_found());
        }
        let existing=sqlx::query("SELECT delivery_id,acknowledged_by,acknowledged_at FROM notification_delivery_acknowledgements WHERE incident_id=$1")
            .bind(incident.as_uuid()).fetch_optional(&mut *tx).await?;
        if let Some(row) = existing {
            if row.try_get::<Uuid, _>("delivery_id")? != id
                || row.try_get::<String, _>("acknowledged_by")? != auth.subject
            {
                return Err(already_acknowledged());
            }
            let at = row.try_get("acknowledged_at")?;
            tx.commit().await?;
            return Ok(NotificationAck {
                delivery_id: id,
                incident_id: incident,
                acknowledged_at: at,
                duplicate: true,
            });
        }
        let now = Utc::now();
        let updated = sqlx::query(
            "UPDATE sre_incidents SET acknowledged_at=$1,acknowledged_by=$2,updated_at=$1
                    WHERE id=$3 AND acknowledged_at IS NULL AND acknowledged_by IS NULL",
        )
        .bind(now)
        .bind(&auth.subject)
        .bind(incident.as_uuid())
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(already_acknowledged());
        }
        let at=sqlx::query_scalar("INSERT INTO notification_delivery_acknowledgements(delivery_id,incident_id,acknowledged_by,acknowledged_at)
            VALUES($1,$2,$3,$4) RETURNING acknowledged_at")
            .bind(id).bind(incident.as_uuid()).bind(&auth.subject).bind(now).fetch_one(&mut *tx).await?;
        let operation = AppliedOperation {
            kind: "acknowledge",
            summary: "Incident acknowledged from notification",
            reason: None,
            related_incident_id: None,
            details: serde_json::json!({"delivery_id":id}),
        };
        persist_operation(&mut tx, auth, &source, &operation, correlation, now).await?;
        tx.commit().await?;
        Ok(NotificationAck {
            delivery_id: id,
            incident_id: incident,
            acknowledged_at: at,
            duplicate: false,
        })
    }
}

fn already_acknowledged() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::conflict_code(
        "incident_already_acknowledged",
        "the first acknowledgement already owns the incident",
    )
}
