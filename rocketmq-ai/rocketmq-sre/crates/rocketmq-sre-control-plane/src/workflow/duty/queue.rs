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

//! Counts, order, rows and diagnosis summaries share one PostgreSQL read
//! snapshot. Later requests replay that projection without keeping a
//! transaction open. The legacy list and its UUID cursors remain separate.

use rocketmq_sre_core::diagnostics::full_registry;
use sqlx::{Row, types::Json};

use super::*;
use crate::ControlPlaneError;

mod pages;
mod storage;

use pages::{Frozen, FrozenItem, Tally};

pub(crate) use storage::sweep;

pub(super) const QUEUE: &str = concat!(
    include_str!("queue.sql"),
    ", authorized AS MATERIALIZED (
        SELECT id FROM page WHERE kind = 'incident'
    ),",
    include_str!("quality.sql"),
    ", totals AS (
        SELECT COALESCE(jsonb_agg(jsonb_build_object(
            'group', group_name, 'carry_over', carry_over, 'total', total, 'incidents', incidents)
            ORDER BY group_name, carry_over), '[]'::jsonb) AS counts
        FROM counts
    )
    SELECT b.*, t.counts, p.*, summary.*
    FROM bounds b CROSS JOIN totals t
    LEFT JOIN page p ON true
    LEFT JOIN diagnosis summary ON p.kind = 'incident' AND summary.incident_id = p.id
    ORDER BY p.ordinal"
);

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum View {
    #[default]
    Overview,
    Incidents,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    #[default]
    All,
    Follow,
    Absolute,
    Calendar,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueQuery {
    pub(crate) cluster_id: ClusterId,
    #[serde(default)]
    view: View,
    #[serde(default)]
    mode: Mode,
    #[serde(default)]
    history: bool,
    limit: Option<u32>,
    pub(crate) cursor: Option<String>,
    preserve_cursor: Option<String>,
    #[serde(default)]
    compare: bool,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    resource: Option<String>,
    status: Option<String>,
    owner: Option<String>,
    severity: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
enum Group {
    CriticalUnacked,
    AckOverdue,
    ResolveOverdue,
    Unacked,
    NeedsEvidence,
    Other,
    History,
}

#[derive(Debug, Deserialize, Serialize)]
struct Count {
    group: Group,
    carry_over: bool,
    total: u64,
    first_cursor: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct QueueItem {
    id: Uuid,
    kind: String,
    group: Group,
    carry_over: bool,
    title: String,
    resource: Option<String>,
    status: String,
    owner: Option<String>,
    severity: Option<String>,
    due_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    diagnosis_summary: Option<DutyDiagnosisSummary>,
}

#[derive(Debug, Serialize)]
pub(crate) struct QueuePage {
    schema_version: &'static str,
    cluster_id: ClusterId,
    view: View,
    mode: Mode,
    history: bool,
    observed_at: DateTime<Utc>,
    window_start: Option<DateTime<Utc>>,
    window_end: Option<DateTime<Utc>>,
    counts: Vec<Count>,
    items: Vec<QueueItem>,
    partial: bool,
    expires_at: DateTime<Utc>,
    first_cursor: String,
    incidents_cursor: String,
    next_cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_updates: Option<bool>,
    warnings: Vec<&'static str>,
}

impl View {
    fn default_limit(self) -> u32 {
        match self {
            Self::Overview => 8,
            Self::Incidents => 50,
        }
    }
}

impl QueueQuery {
    pub(crate) fn references_snapshot(&self) -> bool {
        self.cursor.is_some() || self.preserve_cursor.is_some()
    }

    fn validate(&self, auth: &AuthContext) -> Result<(), ControlPlaneRequestFailure> {
        if !auth.clusters.contains(&self.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "cluster outside duty scope",
            ));
        }
        let limit = self.limit.unwrap_or_else(|| self.view.default_limit());
        let window_ok = match self.mode {
            Mode::All | Mode::Follow => self.from.is_none() && self.to.is_none(),
            Mode::Absolute => self.from.zip(self.to).is_some_and(|(from, to)| from <= to),
            Mode::Calendar => self.from.zip(self.to).is_some_and(|(from, to)| from < to),
        };
        let status_ok = match self.status.as_deref() {
            None => true,
            Some("resolved" | "escalated" | "closed" | "promoted") => self.history,
            Some("new" | "open" | "collecting" | "diagnosing" | "needs_evidence" | "monitoring") => !self.history,
            Some(_) => false,
        };
        let text_ok = [&self.resource, &self.owner].into_iter().flatten().all(|value| {
            !value.is_empty()
                && value.chars().count() <= 512
                && value.trim() == value
                && !value.contains(char::is_control)
        });
        if !(1..=200).contains(&limit)
            || (self.compare && (self.cursor.is_none() || !matches!(self.mode, Mode::Follow)))
            || (self.preserve_cursor.is_some()
                && (self.cursor.is_some() || self.history || !matches!(self.mode, Mode::Follow)))
            || !window_ok
            || !status_ok
            || !text_ok
            || !matches!(
                self.severity.as_deref(),
                None | Some("critical" | "error" | "warning" | "info")
            )
        {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "invalid duty filters or time window",
            ));
        }
        Ok(())
    }
}

impl DutyIncidents {
    pub(crate) async fn queue(
        &self,
        auth: &AuthContext,
        query: &QueueQuery,
    ) -> Result<QueuePage, ControlPlaneRequestFailure> {
        if !auth.clusters.contains(&query.cluster_id) && query.references_snapshot() {
            // Do not read a revoked projection even if cache cleanup fails.
            if storage::invalidate_revoked(&self.repository, auth, query.cluster_id)
                .await
                .is_err()
            {
                tracing::warn!(error_class = "source_unavailable", "duty snapshot invalidation failed");
            }
        }
        query.validate(auth)?;
        if let Some(cursor) = &query.cursor {
            return storage::resume(self, auth, query, cursor).await.map(|(page, _)| page);
        }
        // An independent live read must not evict the visible first page.
        // Recheck the entire frozen scope, including rows beyond this page.
        let preserve = match &query.preserve_cursor {
            Some(cursor) => Some(storage::resume(self, auth, query, cursor).await?.1),
            None => None,
        };
        let frozen = self.freeze(auth, query).await?;
        storage::create(&self.repository, auth, query, frozen, preserve).await
    }

    async fn freeze(&self, auth: &AuthContext, query: &QueueQuery) -> Result<Frozen, ControlPlaneRequestFailure> {
        let rows = sqlx::query(QUEUE)
            .bind(auth.tenant_id.as_uuid())
            .bind(query.cluster_id.as_uuid())
            .bind(MAX_ROWS as i64 + 1)
            .bind(match query.view {
                View::Overview => "overview",
                View::Incidents => "incidents",
            })
            .bind(match query.mode {
                Mode::All => "all",
                Mode::Follow => "follow",
                Mode::Absolute => "absolute",
                Mode::Calendar => "calendar",
            })
            .bind(query.from)
            .bind(query.to)
            .bind(&query.resource)
            .bind(&query.status)
            .bind(&query.owner)
            .bind(&query.severity)
            .bind(query.history)
            .fetch_all(&self.repository.pool)
            .await?;
        // The bounds row survives even when both sources have no matches.
        let first = rows.first().ok_or(sqlx::Error::RowNotFound)?;
        let observed_at: DateTime<Utc> = first.try_get("observed_at")?;
        let Json(counts) = first.try_get::<Json<Vec<Tally>>, _>("counts")?;
        let registry = full_registry().map_err(|_| ControlPlaneError::configuration("diagnostic registry rejected"))?;
        let mut frozen = Frozen::new(
            query,
            observed_at,
            first.try_get("window_start")?,
            first.try_get("window_end")?,
            counts,
        );
        for row in &rows {
            let Some(id) = row.try_get::<Option<Uuid>, _>("id")? else {
                continue;
            };
            if frozen.full() {
                break;
            }
            let kind: String = row.try_get("kind")?;
            let diagnosis_summary = if kind == "incident" {
                let mut summary = projection::project_summary(row, &registry, observed_at)?;
                summary.expire_at(observed_at);
                Some(summary)
            } else {
                None
            };
            let revision = if diagnosis_summary
                .as_ref()
                .is_some_and(|summary| summary.observed_at.is_some())
            {
                row.try_get("revision_id")?
            } else {
                None
            };
            let item = QueueItem {
                id,
                kind,
                diagnosis_summary,
                group: row.try_get("group_name")?,
                carry_over: row.try_get("carry_over")?,
                title: row.try_get("title")?,
                resource: row.try_get("resource")?,
                status: row.try_get("status")?,
                owner: row.try_get("owner")?,
                severity: row.try_get("severity")?,
                due_at: row.try_get("due_at")?,
                updated_at: row.try_get("updated_at")?,
            };
            if !frozen.push(FrozenItem { item, revision }, row.try_get("retained_until")?)? {
                break;
            }
        }
        Ok(frozen)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rocketmq_sre_contracts::TenantId;
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn duty_queue_handles_are_canonical_and_distinct_from_legacy_cursors() {
        let id = Uuid::new_v4();
        let cursor = format!("dq1.{id}");
        assert_eq!(pages::token(&cursor).unwrap(), id);
        for invalid in [
            id.to_string(),
            format!("duty.{id}"),
            format!("dq1.{}", id.simple()),
            format!("{cursor} "),
            format!("dq1.{{{id}}}"),
        ] {
            assert_eq!(pages::token(&invalid).unwrap_err().code(), "duty_snapshot_expired");
        }
    }

    #[test]
    fn duty_queue_empty_pages_have_fixed_replay_handles_and_reject_drifts() {
        let cluster_id = ClusterId::new();
        let query = |filters: Value| {
            let mut value = filters;
            value["cluster_id"] = json!(cluster_id);
            serde_json::from_value::<QueueQuery>(value).unwrap()
        };
        let original = query(json!({}));
        let now = Utc::now();
        let frozen = Frozen::new(&original, now, None, None, vec![]);
        let handles = frozen.handles();
        assert_eq!(handles.len(), 2);
        let first = frozen.page(&original, &handles, 0).unwrap();
        let incidents = frozen.page(&query(json!({"view":"incidents"})), &handles, 1).unwrap();
        assert_eq!(first.incidents_cursor, incidents.first_cursor);
        assert!(first.items.is_empty() && first.counts.is_empty());
        assert!(!first.partial && first.next_cursor.is_none());
        assert_eq!(first.expires_at, now + SNAPSHOT_TTL);
        assert_eq!(
            frozen.page(&original, &handles, 1).unwrap_err().code(),
            "duty_query_mismatch"
        );
        assert_eq!(
            frozen.page(&query(json!({"limit":9})), &handles, 0).unwrap_err().code(),
            "duty_query_mismatch"
        );
    }

    #[test]
    fn duty_queue_rejects_invalid_filters_and_checks_authority_first() {
        let id = ClusterId::new();
        let mut auth = AuthContext {
            tenant_id: TenantId::new(),
            subject: "duty".into(),
            clusters: BTreeSet::from([id]),
            roles: BTreeSet::new(),
        };
        let mut raw = json!({"cluster_id":id});
        for (key, value) in [
            ("compare", json!(true)),
            ("preserve_cursor", json!("invalid")),
            ("limit", json!(0)),
            ("limit", json!(201)),
            ("mode", json!("calendar")),
            ("mode", json!("absolute")),
            ("from", json!("2026-12-01T00:00:00Z")),
            ("resource", json!(" ")),
            ("owner", json!(" x")),
            ("severity", json!("urgent")),
            ("status", json!("resolved")),
        ] {
            raw[key] = value;
            let q: QueueQuery = serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(q.validate(&auth).unwrap_err().code(), "invalid_request");
            raw.as_object_mut().unwrap().remove(key);
        }
        let q: QueueQuery = serde_json::from_value(raw.clone()).unwrap();
        assert!(q.validate(&auth).is_ok());
        assert_eq!(q.view.default_limit(), 8);
        auth.clusters.clear();
        assert_eq!(q.validate(&auth).unwrap_err().code(), "cluster_not_allowed");
        for key in ["tenant_id", "subject"] {
            raw[key] = json!("untrusted");
            assert!(serde_json::from_value::<QueueQuery>(raw.clone()).is_err());
            raw.as_object_mut().unwrap().remove(key);
        }
    }
}
