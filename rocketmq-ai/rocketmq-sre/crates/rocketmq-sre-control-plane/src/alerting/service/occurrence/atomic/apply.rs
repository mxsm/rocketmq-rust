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

use super::*;
use crate::alerting::service::occurrence::ledger::previous;

const SCHEMA: &str = "rocketmq-sre.alert-ingestion.v2";

pub(super) struct Context<'a> {
    pub(super) event: &'a AlertEvent,
    pub(super) auth: &'a AuthContext,
    pub(super) correlation_id: CorrelationId,
    pub(super) base_url: &'a str,
}

pub(super) enum Lookup {
    New,
    Replay(AlertOccurrenceReceipt),
    Conflict,
}

impl Observation {
    // Check the incoming key, not just the current head. A later cycle or a
    // human close must not redirect a retry to a successor.
    pub(super) async fn receipt(&self, tx: &mut Tx<'_>, stream: Uuid) -> Result<Lookup, Failure> {
        let (number, content) = self.identity()?;
        let Some(row) = sqlx::query(
            "SELECT d.id, d.content_digest, d.correlation_result, d.incident_id,
                    CASE WHEN d.atomic_writer THEN d.recurrence ELSE i.reopened_from_incident_id IS NOT NULL END AS recurrence,
                    i.id IS NOT NULL AS verified
             FROM alert_shadow_details d
             JOIN alert_shadow_streams s ON s.id=d.stream_id
             LEFT JOIN incident_alerts ia ON ia.alert_id=d.legacy_alert_id AND ia.incident_id=d.incident_id
                  AND ia.tenant_id=s.tenant_id AND ia.cluster_id=s.cluster_id
             LEFT JOIN sre_incidents i ON i.id=ia.incident_id AND i.tenant_id=s.tenant_id AND i.cluster_id=s.cluster_id
             WHERE d.stream_id=$1 AND d.cycle_key=$2 AND d.ordering_id=$3",
        )
        .bind(stream).bind(self.key.cycle.start.to_rfc3339()).bind(number)
        .fetch_optional(&mut **tx).await? else { return Ok(Lookup::New); };
        let seen = previous(&row, &content)?;
        if !seen.0 {
            // Keep the existing identity for review without storing either payload.
            sqlx::query(
                "INSERT INTO alert_shadow_reviews
                 (tenant_id,cluster_id,source,generation,legacy_alert_id,legacy_sequence_id,reason)
                 SELECT s.tenant_id,s.cluster_id,s.source,s.generation,d.legacy_alert_id,d.legacy_sequence_id,'conflicting_content'
                 FROM alert_shadow_details d JOIN alert_shadow_streams s ON s.id=d.stream_id
                 WHERE d.id=$1 AND s.id=$2 ON CONFLICT DO NOTHING",
            )
            .bind(row.try_get::<Uuid, _>("id")?)
            .bind(stream)
            .execute(&mut **tx)
            .await?;
            return Ok(Lookup::Conflict);
        }
        let decision = self.decide_position(None, Some(seen), None).map_err(review)?;
        let (original, incident) = match decision {
            Decision::Replay(Outcome::Linked(id)) if row.try_get("verified")? => (ReceiptOutcome::Linked, Some(id)),
            Decision::Replay(Outcome::Unmatched) => (ReceiptOutcome::Unmatched, None),
            Decision::Replay(Outcome::Historical) => (ReceiptOutcome::Historical, None),
            _ => return Err(review(Review::IncompatibleStream)),
        };
        Ok(Lookup::Replay(AlertOccurrenceReceipt {
            schema_version: SCHEMA,
            occurrence_id: row.try_get("id")?,
            outcome: ReceiptOutcome::Replayed,
            original_outcome: original,
            incident_id: incident,
            created: false,
            recurrence: row.try_get("recurrence")?,
            entry_id: None,
        }))
    }

    // An old occurrence without an exact stream binding cannot authorize a
    // new incident. Never promote by a topic-only fallback or arrival time.
    async fn verify_history(&self, tx: &mut Tx<'_>, stream: Uuid, event: &AlertEvent) -> Result<(), Failure> {
        let unknown: bool = sqlx::query_scalar(
            "SELECT EXISTS (
               SELECT 1 FROM alert_events a JOIN alert_occurrences o ON o.alert_id=a.id
               WHERE a.tenant_id=$1 AND a.cluster_id=$2 AND a.source=$3 AND a.source_event_id=ANY($4)
                 AND NOT EXISTS (
                     SELECT 1 FROM alert_shadow_details d
                     WHERE d.legacy_sequence_id=o.sequence_id AND d.legacy_alert_id=a.id AND d.stream_id=$5
                       AND d.correlation_result <> 'unverified'
                 )
             )",
        )
        .bind(event.tenant_id.as_uuid())
        .bind(event.cluster_id.as_uuid())
        .bind(source_name(event.source))
        .bind(self.alias_keys(&event.source_event_id))
        .bind(stream)
        .fetch_one(&mut **tx)
        .await?;
        if unknown {
            return Err(Failure::conflict_code(
                "unverified_alert_history",
                "legacy alert history needs scope and cycle review",
            ));
        }
        Ok(())
    }

    pub(super) async fn apply(&self, tx: &mut Tx<'_>, stream: Uuid, context: Context<'_>) -> Result<Applied, Failure> {
        let event = context.event;
        // Distinct canonical resources can present the same upstream key.
        // Serialize before looking for that key under a different binding.
        PostgresRepository::lock_alert_source(tx, event).await?;
        self.verify_history(tx, stream, event).await?;
        let head = self.head(tx, stream).await?;
        let current = head.as_ref().map(ledger::Head::position);
        let same_cycle = head.as_ref().is_some_and(|h| h.key.cycle.start == self.key.cycle.start);
        let matched = head.as_ref().filter(|_| same_cycle).and_then(|h| h.incident);
        let decision = self.decide_position(current.as_ref(), None, matched).map_err(review)?;
        let detail = Uuid::new_v4();
        let (alert_id, sequence) = match decision {
            Decision::HistoryOnly => {
                let id = head.as_ref().ok_or_else(invalid)?.alert_id;
                (
                    id,
                    PostgresRepository::append_alert_occurrence(tx, event, id, format!("occurrence:{detail}")).await?,
                )
            }
            Decision::Advance | Decision::Unmatched => {
                PostgresRepository::store_alert_in(tx, event, Some(detail)).await?
            }
            Decision::Replay(_) => return Err(invalid()),
        };
        let sequence = sequence.ok_or_else(invalid)?;
        self.aliases(tx, stream, &event.source_event_id).await?;
        let cycle = self.key.cycle.start;
        let (outcome, result, link) = match decision {
            Decision::HistoryOnly => (ReceiptOutcome::Historical, "historical", None),
            Decision::Unmatched => (ReceiptOutcome::Unmatched, "unmatched", None),
            Decision::Advance => {
                // A recovery only links within its own cycle. A new firing
                // may follow a previous incident across a fallback-ID change.
                let prior = if same_cycle {
                    matched
                } else {
                    sqlx::query_scalar::<_, Uuid>(
                        "SELECT incident_id FROM alert_shadow_details
                         WHERE stream_id=$1 AND incident_id IS NOT NULL
                         ORDER BY cycle_start DESC, legacy_sequence_id DESC LIMIT 1",
                    )
                    .bind(stream)
                    .fetch_optional(&mut **tx)
                    .await?
                    .map(IncidentId::from_uuid)
                };
                let origin = CorrelationOrigin::Occurrence {
                    id: detail,
                    cycle: cycle.to_rfc3339(),
                    prior,
                    same_cycle,
                };
                let id = AlertEventId::from_uuid(alert_id);
                let correlation = PostgresRepository::correlate_alert_in(
                    tx,
                    context.auth,
                    event,
                    id,
                    context.correlation_id,
                    context.base_url,
                    origin,
                )
                .await?;
                (ReceiptOutcome::Linked, "linked", Some((id, correlation)))
            }
            Decision::Replay(_) => return Err(invalid()),
        };
        let incident = link.as_ref().map(|(_, c)| c.incident_id);
        let created = link.as_ref().is_some_and(|(_, c)| c.created);
        let recurrence = link.as_ref().is_some_and(|(_, c)| c.recurrence);
        let advance = !matches!(decision, Decision::HistoryOnly);
        let (number, content) = self.identity()?;
        let stored = sqlx::query(
            "INSERT INTO alert_shadow_details
             (id, stream_id, legacy_alert_id, legacy_sequence_id, cycle_start, cycle_key, occurred_at, occurred_key,
              ordering_id, content_digest, status, processing_state, correlation_result, incident_id, legacy_status,
              legacy_last_sequence, atomic_writer, recurrence)
             SELECT $1,$2,a.id,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,a.status,a.last_sequence,TRUE,$15
             FROM alert_events a WHERE a.id=$3 AND a.tenant_id=$16 AND a.cluster_id=$17 AND a.source=$18",
        )
        .bind(detail)
        .bind(stream)
        .bind(alert_id)
        .bind(sequence)
        .bind(cycle)
        .bind(cycle.to_rfc3339())
        .bind(self.occurred_at)
        .bind(self.occurred_at.to_rfc3339())
        .bind(number)
        .bind(content)
        .bind(alert_status_name(self.status))
        .bind(if advance { "advanced" } else { "historical" })
        .bind(result)
        .bind(incident.map(|id| id.as_uuid()))
        .bind(recurrence)
        .bind(event.tenant_id.as_uuid())
        .bind(event.cluster_id.as_uuid())
        .bind(source_name(event.source))
        .execute(&mut **tx)
        .await?;
        if stored.rows_affected() != 1 {
            return Err(invalid());
        }
        sqlx::query(
            "UPDATE alert_shadow_streams SET occurrence_count=occurrence_count+1,
             head_id=CASE WHEN $2 THEN $3 ELSE head_id END WHERE id=$1",
        )
        .bind(stream)
        .bind(advance)
        .bind(detail)
        .execute(&mut **tx)
        .await?;
        Ok(Applied {
            receipt: AlertOccurrenceReceipt {
                schema_version: SCHEMA,
                occurrence_id: detail,
                outcome,
                original_outcome: outcome,
                incident_id: incident,
                created,
                recurrence,
                entry_id: None,
            },
            link,
        })
    }
}
