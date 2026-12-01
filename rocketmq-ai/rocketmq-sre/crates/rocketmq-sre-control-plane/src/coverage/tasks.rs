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

use std::collections::{BTreeMap, BTreeSet};

use axum::{
    Json,
    extract::{Query, State},
    http::HeaderMap,
};
use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, TenantId, TimeRange};
use rocketmq_sre_core::diagnostics::{DiagnosticPack, EvidenceRequirement, full_registry};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;
use uuid::Uuid;

use crate::{ControlPlaneRequestFailure, api::AppState, repository::ClusterRepository};

const ROW_LIMIT: usize = 256;
const TASK_LIMIT: usize = 24;

#[cfg(test)]
mod tests;

const UNBOUND: EvidenceRequirement = EvidenceRequirement {
    key: "unknown",
    source: "unknown",
    resource_prefix: "",
    purpose: "The saved finding does not bind a specific source requirement",
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskQuery {
    cluster_id: ClusterId,
    investigation_id: Option<Uuid>,
    revision_id: Option<Uuid>,
    window_start: Option<DateTime<Utc>>,
    window_end: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
pub(crate) struct EvidenceTasks {
    tenant_id: TenantId,
    cluster_id: ClusterId,
    investigation_id: Option<Uuid>,
    revision_id: Option<Uuid>,
    counting_window: TimeRange,
    partial: bool,
    tasks: Vec<Task>,
}

#[derive(Clone, Debug, Serialize)]
struct StoredRead {
    source: String,
    resource: String,
    window: TimeRange,
    limit: u32,
}

#[derive(Serialize)]
struct Task {
    pack: String,
    field: String,
    owner: String,
    object: Option<String>,
    // A generation belongs only to the exact physical source behind a saved reference.
    source_generation: Option<String>,
    status: &'static str,
    observation_window: Option<TimeRange>,
    next_read: Option<StoredRead>,
    known_incidents: usize,
    unlinked_investigations: usize,
}

#[derive(Default)]
struct Bucket {
    incidents: BTreeSet<Uuid>,
    unlinked: BTreeSet<Uuid>,
    representative: Option<Task>,
}

pub(crate) async fn get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<TaskQuery>,
) -> Result<Json<EvidenceTasks>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, Some(query.cluster_id)).await?;
    crate::api::ensure_cluster_authorized(&auth, &state.repository.get(query.cluster_id).await?)?;
    let until: DateTime<Utc> = match (query.investigation_id, query.revision_id) {
        (None, None) => query.window_end.unwrap_or_else(Utc::now),
        (Some(parent), Some(id)) => sqlx::query_scalar(
            "SELECT s.created_at FROM (
             SELECT tenant_id,cluster_id,investigation_id,created_at FROM investigation_run_revisions WHERE id=$1
             UNION ALL SELECT tenant_id,cluster_id,investigation_id,created_at FROM investigation_diagnosis_revisions WHERE id=$1
             ) s JOIN investigations i ON (i.id,i.tenant_id,i.cluster_id)=(s.investigation_id,s.tenant_id,s.cluster_id)
             WHERE s.investigation_id=$2 AND s.tenant_id=$3 AND s.cluster_id=$4",
        ).bind(id).bind(parent).bind(auth.tenant_id.as_uuid()).bind(query.cluster_id.as_uuid())
            .fetch_optional(&state.repository.pool).await?.ok_or_else(ControlPlaneRequestFailure::not_found)?,
        _ => return Err(ControlPlaneRequestFailure::validation("invalid_request","supply the investigation and revision together")),
    };
    let minimum = until.checked_sub_signed(Duration::days(7)).ok_or_else(|| {
        ControlPlaneRequestFailure::validation("invalid_request", "counting window exceeds the supported range")
    })?;
    let (start, clipped) = match (query.window_start, query.window_end) {
        (None, None) => (minimum, false),
        (Some(start), Some(end)) if query.revision_id.is_none() && start <= end && end <= Utc::now() => {
            (start.max(minimum), start < minimum)
        }
        _ => {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "supply a completed counting window for cluster scope or a saved revision",
            ));
        }
    };
    let rows = sqlx::query(include_str!("task_samples.sql"))
        .bind(auth.tenant_id.as_uuid())
        .bind(query.cluster_id.as_uuid())
        .bind(start)
        .bind(until)
        .bind(query.revision_id)
        .bind(query.investigation_id)
        .fetch_all(&state.repository.pool)
        .await?;
    let registry =
        full_registry().map_err(|_| ControlPlaneRequestFailure::configuration("diagnostic registry rejected"))?;
    let mut partial = clipped || rows.len() > ROW_LIMIT;
    let mut buckets = BTreeMap::new();
    for row in rows.iter().take(ROW_LIMIT) {
        let revision: Uuid = row.try_get("id")?;
        let parent: Uuid = row.try_get("investigation_id")?;
        let incident: Option<Uuid> = row.try_get("incident")?;
        let pack_id: String = row.try_get("pack")?;
        let version: String = row.try_get("version")?;
        let Some(pack) = registry
            .resolve(&pack_id)
            .filter(|p| p.version().to_string() == version)
        else {
            partial = true;
            continue;
        };
        let sample = Sample {
            evidence: row.try_get("evidence")?,
            reads: row.try_get("reads")?,
            subject: row.try_get("subject")?,
            parent: row.try_get("parent_resource")?,
            window: row
                .try_get::<Option<Value>, _>("requested_window")?
                .and_then(|v| serde_json::from_value(v).ok()),
            intent: row.try_get("intent")?,
        };
        let requirements: Option<Value> = row.try_get("requirements")?;
        let rules: Option<Value> = row.try_get("rules")?;
        let selected = query.revision_id.is_none()
            || (query.revision_id == Some(revision) && query.investigation_id == Some(parent));
        for (requirement, field, quality) in gaps(pack, requirements.as_ref(), rules.as_ref()) {
            if !identifier(field) {
                partial = true;
                continue;
            }
            let task = sample.task(pack, requirement, field, quality);
            let key = (
                task.pack.clone(),
                requirement.key.to_owned(),
                task.field.clone(),
                task.object.clone(),
                task.source_generation.clone(),
            );
            let bucket: &mut Bucket = buckets.entry(key).or_default();
            if let Some(id) = incident {
                bucket.incidents.insert(id);
            } else {
                bucket.unlinked.insert(parent);
            }
            if selected && bucket.representative.is_none() {
                bucket.representative = Some(task);
            }
        }
    }
    let mut tasks: Vec<_> = buckets
        .into_values()
        .filter_map(|bucket| {
            let mut task = bucket.representative?;
            task.known_incidents = bucket.incidents.len();
            task.unlinked_investigations = bucket.unlinked.len();
            Some(task)
        })
        .collect();
    tasks.sort_by(|a, b| {
        b.known_incidents
            .cmp(&a.known_incidents)
            .then_with(|| a.field.cmp(&b.field))
    });
    partial |= tasks.len() > TASK_LIMIT;
    tasks.truncate(TASK_LIMIT);
    Ok(Json(EvidenceTasks {
        tenant_id: auth.tenant_id,
        cluster_id: query.cluster_id,
        investigation_id: query.investigation_id,
        revision_id: query.revision_id,
        counting_window: TimeRange { start, end: until },
        partial,
        tasks,
    }))
}

struct Sample {
    evidence: Value,
    reads: Value,
    subject: Option<Value>,
    parent: Option<String>,
    window: Option<TimeRange>,
    intent: Option<Value>,
}

fn array(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 160
        && text
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.' | b':'))
}

fn gaps<'a>(
    pack: &dyn DiagnosticPack,
    requirements: Option<&'a Value>,
    rules: Option<&'a Value>,
) -> Vec<(&'static EvidenceRequirement, &'a str, &'a str)> {
    let mut result = Vec::new();
    let compiled: Vec<_> = pack
        .required_evidence()
        .iter()
        .chain(pack.optional_evidence())
        .collect();
    for r in requirements.into_iter().flat_map(array) {
        let Some(req) = compiled.iter().copied().find(|req| Some(req.key) == r["id"].as_str()) else {
            continue;
        };
        let quality = r["quality"].as_str().unwrap_or("unknown");
        if quality == "available" {
            continue;
        }
        let mut fields = array(&r["missing_fields"]).filter_map(Value::as_str).peekable();
        if fields.peek().is_none() {
            result.push((req, req.key, quality));
        }
        result.extend(fields.map(|field| (req, field, quality)));
    }
    if let Some(rules) = rules {
        let fields = array(&rules["missing_required_evidence"])
            .chain(array(&rules["findings"]).flat_map(|f| array(&f["missing_evidence"])));
        for field in fields.filter_map(Value::as_str) {
            // A missing subfield may inherit the sole compiled requirement. Multi-source
            // findings need an explicit matching requirement to offer a read.
            let req = compiled
                .iter()
                .copied()
                .find(|req| field == req.key || field.strip_prefix(req.key).is_some_and(|rest| rest.starts_with('.')))
                .or_else(|| (compiled.len() == 1).then(|| compiled[0]));
            result.push((req.unwrap_or(&UNBOUND), field, "missing"));
        }
    }
    result
}

impl Sample {
    fn task(&self, pack: &dyn DiagnosticPack, req: &EvidenceRequirement, field: &str, quality: &str) -> Task {
        let source = super::capability_source(req.source);
        let accepts = |v: &Value| {
            !req.resource_prefix.is_empty()
                && v["source"]
                    .as_str()
                    .is_some_and(|s| super::capability_source(s) == source)
                && v["resource"]
                    .as_str()
                    .is_some_and(|s| s.starts_with(req.resource_prefix) && safe_resource(s))
        };
        let read = array(&self.reads).find(|r| {
            accepts(r)
                && array(&r["refs"]).any(|v| {
                    v["requirement_id"] == req.key
                        && v["pack"]["pack_id"] == pack.qualified_id()
                        && v["pack"]["pack_version"] == pack.version().to_string()
                })
        });
        let evidence: Vec<_> = array(&self.evidence).filter(|v| accepts(v)).collect();
        let targets: BTreeSet<_> = evidence.iter().filter_map(|e| e["resource"].as_str()).collect();
        let unique_target = if targets.len() == 1 {
            targets.first().copied()
        } else {
            None
        };
        let target = read.and_then(|r| r["resource"].as_str()).or(unique_target).or_else(|| {
            self.intent
                .as_ref()
                .filter(|i| accepts(i))
                .and_then(|i| i["resource"].as_str())
        });
        let matched: Vec<_> = evidence.iter().filter(|e| e["resource"].as_str() == target).collect();
        let generations: Option<BTreeSet<Uuid>> = matched
            .iter()
            .map(|e| {
                e["source_generation"]
                    .as_str()
                    .and_then(|s| s.parse::<Uuid>().ok())
                    .filter(|id| !id.is_nil())
            })
            .collect();
        let source_generation = generations
            .filter(|ids| ids.len() == 1)
            .and_then(|ids| ids.first().map(Uuid::to_string));
        let window = self.window.clone().or_else(|| {
            let first = matched.first()?;
            let start = first["start"].as_str()?;
            let end = first["end"].as_str()?;
            if !matched.iter().all(|e| e["start"] == start && e["end"] == end) {
                return None;
            }
            TimeRange::new(start.parse().ok()?, end.parse().ok()?).ok()
        });
        let status = if read.is_some_and(|r| r["denied"] == true) {
            "unauthorized"
        } else if let Some(failure) = read.and_then(|r| r["failure"].as_str()) {
            match failure {
                "source_rejected" => "rejected",
                "source_unavailable" => "unavailable",
                _ => "unknown",
            }
        } else if !matched.is_empty() && matched.iter().all(|e| e["expired"] == true) {
            "expired"
        } else {
            match quality {
                "stale" => "stale",
                "partial" => "partial",
                "missing" => "missing",
                "unsupported" => "unsupported",
                _ => "unknown",
            }
        };
        let next_read = target.zip(window.as_ref()).map(|(resource, window)| StoredRead {
            source: source.to_owned(),
            resource: resource.to_owned(),
            window: window.clone(),
            limit: 5,
        });
        let subject = self
            .subject
            .as_ref()
            .and_then(|v| Some(format!("{}/{}", v["kind"].as_str()?, v["key"].as_str()?)));
        let object = target
            .map(str::to_owned)
            .or(subject)
            .or_else(|| self.parent.clone())
            .filter(|s| safe_resource(s));
        let owner = component(pack.id(), field, source);
        Task {
            pack: pack.qualified_id(),
            field: field.into(),
            owner: owner.into(),
            object,
            source_generation,
            status,
            observation_window: window,
            next_read,
            known_incidents: 0,
            unlinked_investigations: 0,
        }
    }
}

fn safe_resource(target: &str) -> bool {
    target.len() <= 512
        && target.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-' | b'%' | b'@'))
        })
}

fn component<'a>(pack: &str, field: &str, source: &'a str) -> &'a str {
    match pack {
        "store-pressure" | "store-integrity" | "rocksdb-health" | "tiered-store" => "Broker / Store",
        "namesrv-route" if field.starts_with("broker.") => "Broker",
        "namesrv-route" => "NameServer",
        "send-latency" if field.starts_with("send-latency.client_") => "Client",
        "send-latency" if field == "send-stages.producer_sync" => "Client",
        "send-latency" if field == "send-stages.proxy_forward" => "Proxy",
        "send-latency" if field.starts_with("send-stages") => "Client / Proxy",
        "send-latency" if field.starts_with("send-latency.proxy_") => "Proxy",
        "send-latency" if field.starts_with("send-latency.store_") => "Broker / Store",
        "send-latency" if field.starts_with("send-latency.remoting_") => "Remoting",
        "send-latency" if field.ends_with("correlated_segment_population") => "Client / Proxy / Broker",
        "send-latency" | "broker-health" | "broker-ha" => "Broker",
        "proxy-connectivity" => "Proxy",
        "controller-ha" => "Controller",
        _ => source,
    }
}
