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

use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{
    ClusterId, ConversationAnswerMode, ConversationAnswerRevisionId, ConversationId, ConversationTurnId, EvidenceId,
    InvestigationId, InvestigationResource, TenantId, TimeRange,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row, types::Json};
use uuid::Uuid;

use super::investigation_run_service::scope::resource_subject;
use crate::auth::AuthContext;
use crate::{ControlPlaneRequestFailure as Failure, PostgresRepository};

#[derive(Debug, Default, Deserialize)]
pub(crate) struct PreviewQuery {
    pub investigation_id: Option<InvestigationId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EvidenceState {
    Available,
    Expired,
    Unavailable,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PreviewEvidence {
    pub evidence_id: Option<EvidenceId>,
    pub state: EvidenceState,
    pub window: Option<TimeRange>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WindowState {
    Known,
    Missing,
    Mixed,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct AnswerPreview {
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub conversation_id: ConversationId,
    pub turn_id: ConversationTurnId,
    pub answer_revision_id: ConversationAnswerRevisionId,
    pub revision: i32,
    pub mode: ConversationAnswerMode,
    pub investigation_id: Option<InvestigationId>,
    pub resource: Option<InvestigationResource>,
    pub window_state: WindowState,
    pub window: Option<TimeRange>,
    pub evidence: Vec<PreviewEvidence>,
    pub evidence_truncated: bool,
    pub continuation_run_id: Option<rocketmq_sre_contracts::InvestigationRunId>,
    pub partial: bool,
    pub observed_at: DateTime<Utc>,
}

impl PostgresRepository {
    pub(crate) async fn answer_preview(
        &self,
        auth: &AuthContext,
        conversation: ConversationId,
        answer: ConversationAnswerRevisionId,
        parent: Option<InvestigationId>,
    ) -> Result<AnswerPreview, Failure> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let preview = resolve(&mut tx, auth, conversation, answer, parent).await?;
        tx.commit().await?;
        Ok(preview)
    }
}

/// The same saved source can be revalidated by the investigation admission transaction.
pub(super) async fn resolve(
    conn: &mut PgConnection,
    auth: &AuthContext,
    conversation: ConversationId,
    answer: ConversationAnswerRevisionId,
    selected: Option<InvestigationId>,
) -> Result<AnswerPreview, Failure> {
    let clusters: Vec<_> = auth.clusters.iter().map(|id| id.as_uuid()).collect();
    let row = sqlx::query(
        "SELECT a.revision, to_jsonb(a.mode) AS mode, a.partial, cardinality(a.evidence_ids) AS refs,
                c.cluster_id, c.investigation_id, t.id AS turn_id,
                COALESCE(t.resource, c.resource, t.query_intent->>'resource') AS source_resource,
                statement_timestamp() AS observed_at
         FROM conversation_answer_revisions a JOIN conversation_turns t ON t.id=a.turn_id AND t.conversation_id=a.conversation_id
         JOIN conversations c ON c.id=t.conversation_id AND c.tenant_id=t.tenant_id AND c.cluster_id=t.cluster_id
         WHERE c.tenant_id=$1 AND c.cluster_id=ANY($2) AND c.id=$3 AND a.id=$4
           AND t.status IN ('answered','needs_scope','needs_evidence') AND t.completed_at IS NOT NULL")
        .bind(auth.tenant_id.as_uuid()).bind(&clusters).bind(conversation.as_uuid()).bind(answer.as_uuid())
        .fetch_optional(&mut *conn).await?.ok_or_else(Failure::not_found)?;
    let cluster_id = ClusterId::from_uuid(row.try_get("cluster_id")?);
    let bound = row
        .try_get::<Option<Uuid>, _>("investigation_id")?
        .map(InvestigationId::from_uuid);
    if selected.is_some() && bound.is_some() && selected != bound {
        return Err(Failure::conflict_code(
            "answer_parent_conflict",
            "answer has a different bound investigation",
        ));
    }
    let parent = bound.or(selected);
    let raw_resource: Option<String> = row.try_get("source_resource")?;
    let mut resource = raw_resource
        .as_deref()
        .and_then(|value| resource_subject(value, cluster_id));
    let saved_subject = resource.clone();
    if let Some(id) = parent {
        let raw = sqlx::query_scalar::<_, Option<String>>(
            "SELECT resource FROM investigations WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3",
        )
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(Failure::not_found)?;
        if let Some(value) = raw.as_deref().filter(|value| *value != "cluster/overview") {
            let subject = resource_subject(value, cluster_id);
            if subject.is_none() || (raw_resource.is_some() && resource != subject) {
                return Err(Failure::conflict_code(
                    "answer_parent_resource_mismatch",
                    "investigation resource differs from the saved turn",
                ));
            }
            resource = subject;
        }
    }
    let turn_id = ConversationTurnId::from_uuid(row.try_get("turn_id")?);
    let observed_at = row.try_get("observed_at")?;
    let evidence_rows = sqlx::query(include_str!("answer_preview_evidence.sql"))
        .bind(answer.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .bind(observed_at)
        .fetch_all(&mut *conn)
        .await?;
    let mut evidence = Vec::with_capacity(evidence_rows.len());
    for entry in evidence_rows {
        let id = entry.try_get::<Option<Uuid>, _>("id")?.map(EvidenceId::from_uuid);
        let expired: bool = entry.try_get("expired")?;
        // A newly chosen parent cannot give unrelated evidence a subject missing from the saved answer.
        let reference_resource: Option<String> = entry.try_get("resource")?;
        let subject_matches = resource.is_none()
            || saved_subject == resource
            || bound.is_some()
            || reference_resource
                .as_deref()
                .and_then(|value| resource_subject(value, cluster_id))
                == resource;
        let verified = entry.try_get::<bool, _>("verified")? && subject_matches;
        let state = match (id, verified, expired) {
            (Some(_), true, true) => EvidenceState::Expired,
            (Some(_), true, false) => EvidenceState::Available,
            _ => EvidenceState::Unavailable,
        };
        let window = if state == EvidenceState::Available {
            TimeRange::new(entry.try_get("time_range_start")?, entry.try_get("time_range_end")?).ok()
        } else {
            None
        };
        evidence.push(PreviewEvidence {
            evidence_id: id.filter(|_| verified),
            state,
            window,
        });
    }
    let windows: Vec<_> = evidence.iter().filter_map(|e| e.window.as_ref()).collect();
    let window_state = match windows.first() {
        None => WindowState::Missing,
        Some(first) if windows.iter().all(|other| other == first) => WindowState::Known,
        Some(_) => WindowState::Mixed,
    };
    let window = if window_state == WindowState::Known {
        windows.first().map(|w| (*w).clone())
    } else {
        None
    };
    let evidence_truncated = row.try_get::<i32, _>("refs")? > evidence.len() as i32;
    let partial = row.try_get::<bool, _>("partial")?
        || parent.is_none()
        || resource.is_none()
        || window.is_none()
        || evidence_truncated
        || evidence.iter().any(|item| item.state != EvidenceState::Available);
    let continuation_run_id = if let Some(id) = parent {
        sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM investigation_runs WHERE tenant_id=$1 AND cluster_id=$2 AND investigation_id=$3
             AND run_snapshot ? 'answer_source' AND run_snapshot #>> '{answer_source,answer_revision_id}' = $4",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .bind(id.as_uuid())
        .bind(answer.to_string())
        .fetch_optional(&mut *conn)
        .await?
        .map(rocketmq_sre_contracts::InvestigationRunId::from_uuid)
    } else {
        None
    };
    Ok(AnswerPreview {
        tenant_id: auth.tenant_id,
        cluster_id,
        conversation_id: conversation,
        turn_id,
        answer_revision_id: answer,
        revision: row.try_get("revision")?,
        mode: row.try_get::<Json<ConversationAnswerMode>, _>("mode")?.0,
        investigation_id: parent,
        resource,
        window_state,
        window,
        evidence,
        evidence_truncated,
        continuation_run_id,
        partial,
        observed_at,
    })
}
