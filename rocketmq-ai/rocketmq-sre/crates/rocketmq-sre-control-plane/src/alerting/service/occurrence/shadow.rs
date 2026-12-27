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

//! Isolated comparison for explicitly enabled source generations. The business
//! writer is the sole owner of legacy alerts, Incident links and delivery intents.

use std::time::Duration;

use sqlx::{Postgres, Row, Transaction};

use super::ledger::{Head, invalid, previous};
use super::*;

type Failure = ControlPlaneRequestFailure;
type Tx<'a> = Transaction<'a, Postgres>;

struct Legacy {
    id: Uuid,
    occurrence: i64,
    generation: i64,
    status: String,
    sequence: i64,
    incident: Option<IncidentId>,
}

impl Legacy {
    async fn review(&self, tx: &mut Tx<'_>, reason: Review) -> Result<(), Failure> {
        let code = match reason {
            Review::MissingContext => "missing_context",
            Review::InvalidTarget => "invalid_target",
            Review::InvalidSequence => "invalid_sequence",
            Review::IncompatibleStream => "incompatible_stream",
            Review::ConflictingContent => "conflicting_content",
            #[cfg(test)]
            Review::AmbiguousAlias => "ambiguous_alias",
        };
        sqlx::query(
            "INSERT INTO alert_shadow_reviews (tenant_id, cluster_id, source, generation, legacy_alert_id,
                                                legacy_sequence_id, reason)
             SELECT tenant_id, cluster_id, source, $2, id, $3, $4 FROM alert_events WHERE id = $1
             ON CONFLICT DO NOTHING",
        )
        .bind(self.id)
        .bind(self.generation)
        .bind(self.occurrence)
        .bind(code)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

/// One source scope per webhook. A disabled scope, timeout or failure stops
/// comparison for the rest of the batch without cancelling the business path.
pub(in crate::alerting::service) struct Batch {
    remaining: Duration,
}

impl Default for Batch {
    fn default() -> Self {
        Self {
            remaining: Duration::from_secs(2),
        }
    }
}

impl Batch {
    pub(in crate::alerting::service) async fn observe(
        &mut self,
        repository: &PostgresRepository,
        event: &AlertEvent,
        legacy_id: Uuid,
        linked: IncidentId,
        origin: Option<(&AlertmanagerWebhook, &AlertmanagerAlert)>,
    ) {
        if self.remaining.is_zero() {
            return;
        }
        let start = tokio::time::Instant::now();
        let comparison = record(repository, event, legacy_id, Some(linked), origin);
        self.remaining = match tokio::time::timeout(self.remaining, comparison).await {
            Ok(Ok(Capture::Recorded)) => self.remaining.saturating_sub(start.elapsed()),
            Ok(Ok(Capture::Inactive)) => Duration::ZERO,
            Ok(Err(_)) | Err(_) => {
                tracing::warn!(
                    error_class = "shadow_unavailable",
                    "alert comparison stopped for this batch"
                );
                Duration::ZERO
            }
        };
    }
}

pub(super) enum Capture {
    Inactive,
    Recorded,
}

pub(super) async fn record(
    repository: &PostgresRepository,
    event: &AlertEvent,
    legacy_id: Uuid,
    linked: Option<IncidentId>,
    origin: Option<(&AlertmanagerWebhook, &AlertmanagerAlert)>,
) -> Result<Capture, Failure> {
    let mut tx = repository.pool.begin().await?;
    // Dropping a future alone does not bound database-side lock waits.
    sqlx::query("SELECT set_config('lock_timeout', '250ms', true), set_config('statement_timeout', '1500ms', true)")
        .execute(&mut *tx)
        .await?;
    let row = sqlx::query(
        "SELECT g.generation, g.ordering_mode, a.status, a.last_sequence, o.sequence_id,
                (SELECT ia.incident_id FROM incident_alerts ia
                 WHERE ia.alert_id = a.id AND ia.tenant_id = a.tenant_id AND ia.cluster_id = a.cluster_id
                   AND ia.incident_id = $7) AS linked
         FROM alert_shadow_generations g
         JOIN alert_events a ON a.tenant_id = g.tenant_id AND a.cluster_id = g.cluster_id AND a.source = g.source
         JOIN alert_occurrences o ON o.alert_id = a.id
         WHERE g.enabled AND g.tenant_id = $1 AND g.cluster_id = $2 AND g.source = $3
           AND a.id = $4 AND a.source_event_id = $5 AND o.source_occurrence_id = $6
         FOR SHARE OF g",
    )
    .bind(event.tenant_id.as_uuid())
    .bind(event.cluster_id.as_uuid())
    .bind(source_name(event.source))
    .bind(legacy_id)
    .bind(&event.source_event_id)
    .bind(format!("{}:{}", event.source_event_id, event.sequence))
    .bind(linked.map(|id| id.as_uuid()))
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(Capture::Inactive);
    };
    let mode = match row.try_get::<&str, _>("ordering_mode")? {
        "event_time" => Mode::EventTime,
        "strict_sequence" => Mode::StrictSequence,
        _ => return Err(invalid()),
    };
    let legacy = Legacy {
        id: legacy_id,
        generation: row.try_get("generation")?,
        occurrence: row.try_get("sequence_id")?,
        incident: row.try_get::<Option<Uuid>, _>("linked")?.map(IncidentId::from_uuid),
        status: row.try_get("status")?,
        sequence: row.try_get("last_sequence")?,
    };
    let generation = Generation {
        id: u64::try_from(legacy.generation).map_err(|_| invalid())?,
        mode,
    };
    // The integration and unified envelopes have no verified cycle start.
    let observation = origin
        .ok_or(Review::MissingContext)
        .and_then(|(webhook, alert)| Observation::alertmanager(event, webhook, alert, Some(generation)));
    match observation {
        Ok(item) => item.persist(&mut tx, &legacy, &event.source_event_id).await?,
        Err(reason) => legacy.review(&mut tx, reason).await?,
    }
    tx.commit().await?;
    Ok(Capture::Recorded)
}

impl Observation {
    async fn persist(&self, tx: &mut Tx<'_>, legacy: &Legacy, upstream: &str) -> Result<(), Failure> {
        let stream = self.lock_stream(tx).await?;
        self.aliases(tx, stream, upstream).await?;
        let cycle = self.key.cycle.start;
        let (number, content) = self.identity()?;
        let seen = sqlx::query(
            "SELECT content_digest, correlation_result, incident_id FROM alert_shadow_details
             WHERE stream_id=$1 AND cycle_key=$2 AND ordering_id=$3",
        )
        .bind(stream)
        .bind(cycle.to_rfc3339())
        .bind(number)
        .fetch_optional(&mut **tx)
        .await?
        .map(|row| previous(&row, &content))
        .transpose()?;
        let head = self.head(tx, stream).await?;
        let current = head.as_ref().map(Head::position);
        // A first recovery is unmatched even if the legacy path just created
        // an Incident. Do not inherit associations across cycle boundaries.
        let matched = match self.status {
            AlertStatus::Firing => legacy.incident,
            AlertStatus::Resolved => head
                .as_ref()
                .filter(|h| h.key.cycle.start == cycle)
                .and_then(|h| h.incident),
        };
        let (advanced, result, incident) = match self.decide_position(current.as_ref(), seen, matched) {
            Err(reason) => return legacy.review(tx, reason).await,
            Ok(Decision::Replay(_)) => return Ok(()),
            Ok(Decision::HistoryOnly) => (false, "historical", None),
            Ok(Decision::Unmatched) => (true, "unmatched", None),
            Ok(Decision::Advance) => (true, if matched.is_some() { "linked" } else { "unverified" }, matched),
        };
        let projected = if advanced {
            self.status
        } else {
            head.as_ref().ok_or_else(invalid)?.status
        };
        let reason = if alert_status_name(projected) != legacy.status {
            Some("status_mismatch")
        } else if !advanced {
            Some("history_only")
        } else if result == "unmatched" && legacy.incident.is_some() {
            Some("unmatched_recovery")
        } else {
            None
        };
        let detail = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO alert_shadow_details
             (id,stream_id,legacy_alert_id,legacy_sequence_id,cycle_start,cycle_key,occurred_at,occurred_key,
              ordering_id,content_digest,status,processing_state,correlation_result,incident_id,
              legacy_status,legacy_last_sequence,difference_reason)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
        )
        .bind(detail)
        .bind(stream)
        .bind(legacy.id)
        .bind(legacy.occurrence)
        .bind(cycle)
        .bind(cycle.to_rfc3339())
        .bind(self.occurred_at)
        .bind(self.occurred_at.to_rfc3339())
        .bind(number)
        .bind(content)
        .bind(alert_status_name(self.status))
        .bind(if advanced { "advanced" } else { "historical" })
        .bind(result)
        .bind(incident.map(|id| id.as_uuid()))
        .bind(&legacy.status)
        .bind(legacy.sequence)
        .bind(reason)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE alert_shadow_streams SET occurrence_count=occurrence_count+1,
             head_id=CASE WHEN $2 THEN $3 ELSE head_id END WHERE id=$1",
        )
        .bind(stream)
        .bind(advanced)
        .bind(detail)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}
