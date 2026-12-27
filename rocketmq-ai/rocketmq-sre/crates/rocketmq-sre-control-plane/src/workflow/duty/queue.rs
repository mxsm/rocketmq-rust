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

//! A bounded first page. Counts, clock, selected IDs and visible diagnosis
//! summaries come from the same statement snapshot. No replay cursor yet.

use rocketmq_sre_core::diagnostics::full_registry;
use sqlx::{Row, types::Json};

use super::*;
use crate::ControlPlaneError;

const QUEUE: &str = concat!(
    include_str!("queue.sql"),
    ", authorized AS MATERIALIZED (
        SELECT id FROM page WHERE kind = 'incident'
    ),",
    include_str!("quality.sql"),
    ", totals AS (
        SELECT COALESCE(jsonb_agg(jsonb_build_object(
            'group', group_name, 'carry_over', carry_over, 'total', total)
            ORDER BY group_name, carry_over), '[]'::jsonb) AS counts
        FROM counts
    )
    SELECT b.*, t.counts, p.*, summary.*
    FROM bounds b CROSS JOIN totals t
    LEFT JOIN page p ON true
    LEFT JOIN diagnosis summary ON p.kind = 'incident' AND summary.incident_id = p.id
    ORDER BY p.ordinal"
);

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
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

#[derive(Deserialize)]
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
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    resource: Option<String>,
    status: Option<String>,
    owner: Option<String>,
    severity: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, sqlx::Type)]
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
}

#[derive(Debug, Serialize)]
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
    next_cursor: Option<String>,
    warnings: Vec<&'static str>,
}

impl QueueQuery {
    fn validate(&self, auth: &AuthContext) -> Result<u32, ControlPlaneRequestFailure> {
        if !auth.clusters.contains(&self.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "cluster outside duty scope",
            ));
        }
        let limit = self.limit.unwrap_or(match self.view {
            View::Overview => 8,
            View::Incidents => 50,
        });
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
        Ok(limit)
    }
}

impl DutyIncidents {
    pub(crate) async fn queue(
        &self,
        auth: &AuthContext,
        query: &QueueQuery,
    ) -> Result<QueuePage, ControlPlaneRequestFailure> {
        let limit = query.validate(auth)?;
        let rows = sqlx::query(QUEUE)
            .bind(auth.tenant_id.as_uuid())
            .bind(query.cluster_id.as_uuid())
            .bind(i64::from(limit))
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
        let Json(counts) = first.try_get::<Json<Vec<Count>>, _>("counts")?;
        let registry = full_registry().map_err(|_| ControlPlaneError::configuration("diagnostic registry rejected"))?;
        let mut items = Vec::with_capacity(rows.len());
        for row in &rows {
            let Some(id) = row.try_get::<Option<Uuid>, _>("id")? else {
                continue;
            };
            let kind: String = row.try_get("kind")?;
            let diagnosis_summary = if kind == "incident" {
                let mut summary = projection::project_summary(row, &registry, observed_at)?;
                summary.expire_at(observed_at);
                Some(summary)
            } else {
                None
            };
            items.push(QueueItem {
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
            });
        }
        let partial = counts.iter().map(|count| count.total).sum::<u64>() > items.len() as u64;
        Ok(QueuePage {
            schema_version: "rocketmq-sre.duty-queue.v1",
            cluster_id: query.cluster_id,
            view: query.view,
            mode: query.mode,
            history: query.history,
            observed_at,
            window_start: first.try_get("window_start")?,
            window_end: first.try_get("window_end")?,
            counts,
            items,
            partial,
            next_cursor: None,
            warnings: if partial {
                vec!["duty_first_page_only"]
            } else {
                Vec::new()
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rocketmq_sre_contracts::TenantId;
    use serde_json::json;

    use super::*;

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
        assert_eq!(q.validate(&auth).unwrap(), 8);
        auth.clusters.clear();
        assert_eq!(q.validate(&auth).unwrap_err().code(), "cluster_not_allowed");
        for key in ["cursor", "tenant_id", "subject"] {
            raw[key] = json!("untrusted");
            assert!(serde_json::from_value::<QueueQuery>(raw.clone()).is_err());
            raw.as_object_mut().unwrap().remove(key);
        }
    }
}
