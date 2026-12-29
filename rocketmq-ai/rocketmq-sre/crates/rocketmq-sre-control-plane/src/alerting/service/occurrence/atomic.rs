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

//! One transaction per observation. Route the authenticated source before
//! consulting idempotency keys. SSE is published only after a successful commit.

use sqlx::Postgres;
use sqlx::Row;
use sqlx::Transaction;

use super::ledger::invalid;
use super::*;
use crate::alerting::model::AlertOccurrenceReceipt;
use crate::alerting::model::ReceiptOutcome;
use crate::alerting::repository::ensure_cluster_scope;

mod apply;

type Tx<'a> = Transaction<'a, Postgres>;
type Failure = ControlPlaneRequestFailure;

pub(in crate::alerting::service) fn incompatible() -> Failure {
    Failure::conflict_code(
        "alert_receipt_version_mismatch",
        "the requested alert receipt does not match the source writer",
    )
}

fn paused() -> Failure {
    Failure::conflict_code(
        "alert_writer_paused",
        "this source only accepts committed receipt replays",
    )
}

fn review(reason: Review) -> Failure {
    let code = match reason {
        Review::MissingContext => "alert_cycle_required",
        Review::InvalidSequence => "invalid_alert_sequence",
        Review::InvalidTarget => "invalid_alert_target",
        Review::IncompatibleStream => "incompatible_alert_stream",
        Review::ConflictingContent => "conflicting_alert_content",
        #[cfg(test)]
        Review::AmbiguousAlias => "ambiguous_alert_alias",
    };
    Failure::conflict_code(code, "alert identity or ordering requires source review")
}

struct Writer {
    generation: Generation,
    replay_only: bool,
}

async fn writer(tx: &mut Tx<'_>, auth: &AuthContext, event: &AlertEvent) -> Result<Option<Writer>, Failure> {
    if event.tenant_id != auth.tenant_id || !auth.clusters.contains(&event.cluster_id) {
        return Err(Failure::forbidden(
            "cluster_not_allowed",
            "alert is outside the authenticated scope",
        ));
    }
    ensure_cluster_scope(tx, auth.tenant_id, event.cluster_id).await?;
    let source = source_name(event.source);
    // The promotion trigger takes the exclusive counterpart even when no
    // writer exists. A fresh snapshot then observes any committed promotion.
    sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))")
        .bind(format!(
            "alert-writer:{}:{}:{}",
            event.tenant_id, event.cluster_id, source
        ))
        .execute(&mut **tx)
        .await?;
    let Some(row) = sqlx::query(
        "SELECT w.generation, w.mode FROM alert_occurrence_writers w
         WHERE w.tenant_id=$1 AND w.cluster_id=$2 AND w.source=$3 FOR SHARE OF w",
    )
    .bind(event.tenant_id.as_uuid())
    .bind(event.cluster_id.as_uuid())
    .bind(source)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };
    // Disabled scopes must not block on comparison tables.
    let ordering: String = sqlx::query_scalar(
        "SELECT ordering_mode FROM alert_shadow_generations
         WHERE tenant_id=$1 AND cluster_id=$2 AND source=$3 AND generation=$4 FOR SHARE",
    )
    .bind(event.tenant_id.as_uuid())
    .bind(event.cluster_id.as_uuid())
    .bind(source)
    .bind(row.try_get::<i64, _>("generation")?)
    .fetch_one(&mut **tx)
    .await?;
    let generation = Generation {
        id: u64::try_from(row.try_get::<i64, _>("generation")?).map_err(|_| invalid())?,
        mode: match ordering.as_str() {
            "event_time" => Mode::EventTime,
            "strict_sequence" => Mode::StrictSequence,
            _ => return Err(invalid()),
        },
    };
    Ok(Some(Writer {
        generation,
        replay_only: row.try_get::<&str, _>("mode")? == "replay_only",
    }))
}

pub(in crate::alerting::service) async fn require_legacy(
    tx: &mut Tx<'_>,
    auth: &AuthContext,
    event: &AlertEvent,
) -> Result<(), Failure> {
    if writer(tx, auth, event).await?.is_some() {
        return Err(incompatible());
    }
    Ok(())
}

impl Observation {
    fn integration(
        event: &AlertEvent,
        request: &IntegrationEventRequest,
        generation: Generation,
    ) -> Result<Self, Review> {
        let sequence = request.sequence.to_string();
        Self::new(
            event,
            SourceId::Upstream(event.source_event_id.clone()),
            Self::target(event)?,
            Some(generation),
            SourceFacts {
                start: request.starts_at,
                end: (event.status == AlertStatus::Resolved || Some(event.occurred_at) != request.starts_at)
                    .then_some(event.occurred_at),
                sequence: Some(&sequence),
            },
        )
    }
}

enum Origin<'a> {
    Webhook(&'a AlertmanagerWebhook, &'a AlertmanagerAlert),
    Integration(&'a IntegrationEventRequest),
}

pub(super) struct Applied {
    receipt: AlertOccurrenceReceipt,
    link: Option<(AlertEventId, CorrelationResult)>,
}

impl AlertingService {
    pub(crate) async fn ingest_alertmanager_v2(
        &self,
        auth: &AuthContext,
        webhook: &AlertmanagerWebhook,
        correlation_id: CorrelationId,
    ) -> Result<Vec<AlertOccurrenceReceipt>, Failure> {
        webhook.validate()?;
        let received_at = Utc::now();
        let mut receipts = Vec::with_capacity(webhook.alerts.len());
        for alert in &webhook.alerts {
            let event = normalize_alertmanager(auth, webhook, alert, received_at)?;
            receipts.push(
                self.ingest_occurrence(auth, event, correlation_id, Origin::Webhook(webhook, alert), None)
                    .await?,
            );
        }
        Ok(receipts)
    }

    pub(crate) async fn ingest_integration_v2(
        &self,
        auth: &AuthContext,
        request: &IntegrationEventRequest,
        correlation_id: CorrelationId,
        entry: Option<&AlertEntry<'_>>,
    ) -> Result<AlertOccurrenceReceipt, Failure> {
        if entry.is_some() {
            request.validate_unified_alert()?;
        } else {
            request.validate()?;
        }
        let event = normalize_integration_event(auth, request)?;
        self.ingest_occurrence(auth, event, correlation_id, Origin::Integration(request), entry)
            .await
    }

    async fn ingest_occurrence(
        &self,
        auth: &AuthContext,
        event: AlertEvent,
        correlation_id: CorrelationId,
        origin: Origin<'_>,
        entry: Option<&AlertEntry<'_>>,
    ) -> Result<AlertOccurrenceReceipt, Failure> {
        let mut tx = self.repository.pool.begin().await?;
        let route = writer(&mut tx, auth, &event).await?.ok_or_else(incompatible)?;
        let item = match origin {
            Origin::Webhook(webhook, alert) => {
                Observation::alertmanager(&event, webhook, alert, Some(route.generation))
            }
            Origin::Integration(request) => Observation::integration(&event, request, route.generation),
        }
        .map_err(review)?;
        let existing = match entry {
            Some(entry) => entry.lock(&mut tx, auth).await?,
            None => None,
        };
        let stream = item.lock_stream(&mut tx).await?;
        let mut applied = match item.receipt(&mut tx, stream).await? {
            apply::Lookup::Conflict => {
                // Only the idempotent review has been written at this point.
                tx.commit().await?;
                return Err(review(Review::ConflictingContent));
            }
            apply::Lookup::Replay(receipt) => Applied { receipt, link: None },
            apply::Lookup::New => {
                if route.replay_only {
                    return Err(paused());
                }
                if existing.is_some() {
                    return Err(incompatible());
                }
                let context = apply::Context {
                    event: &event,
                    auth,
                    correlation_id,
                    base_url: &self.public_base_url,
                };
                item.apply(&mut tx, stream, context).await?
            }
        };
        let receipt = &mut applied.receipt;
        let mut published_entry = None;
        if let Some(entry) = entry {
            receipt.entry_id = Some(match existing {
                Some(ExistingAlertEntry::Occurrence {
                    entry_id,
                    occurrence_id,
                }) if occurrence_id == receipt.occurrence_id => entry_id,
                Some(_) => return Err(incompatible()),
                None if route.replay_only => return Err(paused()),
                None => {
                    let entry_id = if let Some(incident) = receipt.incident_id {
                        let linked = entry.link(&mut tx, auth, incident, correlation_id).await?;
                        let id = linked.entry_id;
                        published_entry = Some(linked);
                        id
                    } else {
                        Uuid::new_v4()
                    };
                    entry
                        .remember(&mut tx, auth, entry_id, receipt.occurrence_id, correlation_id)
                        .await?;
                    entry_id
                }
            });
        }
        tx.commit().await?;
        if let Some((alert_id, result)) = applied.link {
            self.publish_link(&event, alert_id, &result, correlation_id);
            if let Some(linked) = published_entry {
                self.workflow.publish_external(WorkflowStreamEvent {
                    tenant_id: auth.tenant_id,
                    cluster_id: event.cluster_id,
                    aggregate_type: "incident",
                    aggregate_id: linked.target_id.to_string(),
                    event_type: "event_entry_created",
                    payload: json!({
                        "entry_id": linked.entry_id, "source_kind": linked.source_kind,
                        "target_kind": linked.target_kind, "target_id": linked.target_id,
                    }),
                    correlation_id,
                    occurred_at: linked.accepted_at,
                });
            }
        }
        Ok(applied.receipt)
    }
}
