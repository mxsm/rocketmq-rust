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

//! Bounded incident projection for the duty queue. A cursor identifies a single
//! immutable page in this process. Losing it requires an explicit fresh read.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{ClusterId, Incident};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ControlPlaneRequestFailure, PostgresRepository, auth::AuthContext};

mod projection;
pub(crate) mod queue;
#[cfg(test)]
mod tests;

const MAX_ROWS: usize = 2_000;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_SNAPSHOTS: usize = 32;
const MAX_PER_SUBJECT: usize = 3;
const SNAPSHOT_TTL: chrono::Duration = chrono::Duration::seconds(120);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DutyQuery {
    pub cluster_id: ClusterId,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, Default, PartialEq)]
struct DutyDiagnosisSummary {
    revision_count: Option<u64>,
    latest_diagnosis_partial: Option<bool>,
    observed_at: Option<DateTime<Utc>>,
    valid_until: Option<DateTime<Utc>>,
    source_gaps: Vec<String>,
}

impl DutyDiagnosisSummary {
    fn expire_at(&mut self, now: DateTime<Utc>) {
        if self.valid_until.is_some_and(|until| until < now) {
            self.latest_diagnosis_partial = None;
            self.source_gaps.push("evidence_stale".into());
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct DutyIncidentRow {
    incident: Incident,
    diagnosis_summary: Option<DutyDiagnosisSummary>,
    #[serde(skip)]
    revision_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
pub(crate) struct DutyIncidentPage {
    schema_version: &'static str,
    observed_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    items: Vec<DutyIncidentRow>,
    first_cursor: String,
    next_cursor: Option<String>,
    partial: bool,
    warnings: Vec<&'static str>,
}

struct Snapshot {
    auth: AuthContext,
    cluster: ClusterId,
    limit: usize,
    observed_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    rows: Vec<DutyIncidentRow>,
    bytes: usize,
    cursors: Vec<Uuid>,
    truncated: bool,
}

fn expired() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::conflict_code("duty_snapshot_expired", "refresh the incident list")
}

fn denied() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::forbidden("duty_scope_mismatch", "incident snapshot scope is no longer authorized")
}

impl Snapshot {
    fn new(auth: &AuthContext, cluster: ClusterId, limit: usize, now: DateTime<Utc>) -> Self {
        Self {
            auth: auth.clone(),
            cluster,
            limit,
            observed_at: now,
            expires_at: now + SNAPSHOT_TTL,
            rows: Vec::new(),
            bytes: 0,
            cursors: vec![Uuid::new_v4()],
            truncated: false,
        }
    }

    fn push(&mut self, row: DutyIncidentRow) -> Result<bool, ControlPlaneRequestFailure> {
        self.bytes += serde_json::to_vec(&row)
            .map_err(ControlPlaneRequestFailure::configuration_source)?
            .len();
        if self.bytes > MAX_BYTES || self.rows.len() >= MAX_ROWS {
            self.truncated = true;
            return Ok(false);
        }
        if !self.rows.is_empty() && self.rows.len().is_multiple_of(self.limit) {
            self.cursors.push(Uuid::new_v4());
        }
        self.rows.push(row);
        Ok(true)
    }

    fn owned_by(&self, auth: &AuthContext) -> bool {
        self.auth.tenant_id == auth.tenant_id && self.auth.subject == auth.subject
    }

    fn page(&self, index: usize, now: DateTime<Utc>) -> Result<DutyIncidentPage, ControlPlaneRequestFailure> {
        if now >= self.expires_at {
            return Err(expired());
        }
        let mut items = self
            .rows
            .iter()
            .skip(index * self.limit)
            .take(self.limit)
            .cloned()
            .collect::<Vec<_>>();
        for row in &mut items {
            if let Some(summary) = &mut row.diagnosis_summary {
                summary.expire_at(now);
            }
        }
        Ok(DutyIncidentPage {
            schema_version: "rocketmq-sre.duty-incidents.v1",
            observed_at: self.observed_at,
            expires_at: self.expires_at,
            items,
            first_cursor: format!("duty.{}", self.cursors.first().ok_or_else(expired)?),
            next_cursor: self.cursors.get(index + 1).map(|id| format!("duty.{id}")),
            partial: self.truncated,
            warnings: if self.truncated {
                vec!["duty_snapshot_truncated"]
            } else {
                Vec::new()
            },
        })
    }
}

#[derive(Default)]
struct Snapshots(VecDeque<Arc<Snapshot>>);

impl Snapshots {
    fn insert(&mut self, snapshot: Arc<Snapshot>, now: DateTime<Utc>) {
        self.0.retain(|s| s.expires_at > now);
        if self.0.iter().filter(|s| s.owned_by(&snapshot.auth)).count() >= MAX_PER_SUBJECT
            && let Some(i) = self.0.iter().position(|s| s.owned_by(&snapshot.auth))
        {
            self.0.remove(i);
        }
        if self.0.len() >= MAX_SNAPSHOTS {
            self.0.pop_front();
        }
        self.0.push_back(snapshot);
    }

    fn resolve(
        &mut self,
        cursor: &str,
        auth: &AuthContext,
        query: &DutyQuery,
        now: DateTime<Utc>,
    ) -> Result<(Arc<Snapshot>, usize), ControlPlaneRequestFailure> {
        let id = cursor
            .strip_prefix("duty.")
            .and_then(|s| Uuid::parse_str(s).ok())
            .filter(|id| cursor == format!("duty.{id}"))
            .ok_or_else(expired)?;
        self.0.retain(|s| s.expires_at > now);
        for snapshot in &self.0 {
            if let Some(i) = snapshot.cursors.iter().position(|x| *x == id) {
                if !snapshot.owned_by(auth) || snapshot.cluster != query.cluster_id {
                    return Err(denied());
                }
                if snapshot.auth.roles != auth.roles || snapshot.auth.clusters != auth.clusters {
                    self.0.retain(|s| !s.owned_by(auth));
                    return Err(denied());
                }
                if query.limit.is_some_and(|n| n as usize != snapshot.limit) {
                    return Err(expired());
                }
                return Ok((snapshot.clone(), i));
            }
        }
        Err(expired())
    }
}

#[derive(Clone)]
pub(crate) struct DutyIncidents {
    repository: PostgresRepository,
    snapshots: Arc<Mutex<Snapshots>>,
}

impl DutyIncidents {
    pub(crate) fn new(repository: PostgresRepository) -> Self {
        Self {
            repository,
            snapshots: Default::default(),
        }
    }

    fn snapshots(&self) -> Result<std::sync::MutexGuard<'_, Snapshots>, ControlPlaneRequestFailure> {
        self.snapshots.lock().map_err(|_| expired())
    }

    pub(crate) async fn page(
        &self,
        auth: &AuthContext,
        query: &DutyQuery,
    ) -> Result<DutyIncidentPage, ControlPlaneRequestFailure> {
        if !auth.clusters.contains(&query.cluster_id) {
            self.snapshots()?.0.retain(|s| !s.owned_by(auth));
            return Err(denied());
        }
        let limit = query.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "limit must be between 1 and 200",
            ));
        }
        let Some(cursor) = &query.cursor else {
            let snapshot = Arc::new(projection::load(&self.repository, auth, query, limit as usize).await?);
            let now = Utc::now();
            let page = snapshot.page(0, now)?;
            self.snapshots()?.insert(snapshot, now);
            return Ok(page);
        };
        let (snapshot, index) = self.snapshots()?.resolve(cursor, auth, query, Utc::now())?;
        let rows = &snapshot.rows[index * snapshot.limit..snapshot.rows.len().min((index + 1) * snapshot.limit)];
        if !projection::still_visible(&self.repository, &snapshot, rows).await? {
            self.snapshots()?.0.retain(|s| !Arc::ptr_eq(s, &snapshot));
            return Err(denied());
        }
        snapshot.page(index, Utc::now())
    }
}

#[test]
fn duty_cursor_binds_the_exact_scope_and_expires_at_the_deadline() {
    let now = Utc::now();
    let cluster_id = ClusterId::new();
    let auth = AuthContext {
        tenant_id: rocketmq_sre_contracts::TenantId::new(),
        subject: "responder".into(),
        roles: ["observer".to_string()].into(),
        clusters: [cluster_id].into(),
    };
    let query = DutyQuery {
        cluster_id,
        limit: None,
        cursor: None,
    };
    let mut cache = Snapshots::default();
    let mut tokens = Vec::new();
    for _ in 0..4 {
        let mut snapshot = Snapshot::new(&auth, cluster_id, 50, now);
        snapshot.cursors.push(Uuid::new_v4());
        tokens.push(snapshot.page(0, now).unwrap().next_cursor.unwrap());
        cache.insert(Arc::new(snapshot), now);
    }
    assert_eq!(cache.0.len(), 3);
    assert!(cache.resolve(&tokens[0], &auth, &query, now).is_err());
    assert!(cache.resolve(&tokens[2], &auth, &query, now).is_ok());
    assert!(cache.resolve(&tokens[2][5..], &auth, &query, now).is_err());
    assert!(cache.resolve(&tokens[2], &auth, &query, now + SNAPSHOT_TTL).is_err());
    assert!(cache.0.is_empty());
}
