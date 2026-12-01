// Copyright 2023 The RocketMQ Rust Authors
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

#[cfg(test)]
mod tests;

use rocketmq_sre_contracts::{CoverageStatus, EvidenceExposure, Sensitivity};
use serde_json::{Value, json};

use super::{TempoSource, bounded_future, bounded_response, parse_json, require_label, validate_identifier};
use crate::{ConnectorError, read_gateway::ReadContext, sources::SourceOutput};

const MAX_TRACES: usize = 8;
const MAX_SPANS: usize = 32;

impl TempoSource {
    pub(crate) async fn send_stages(
        &self,
        context: &ReadContext<'_>,
        topic: &str,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<SourceOutput, ConnectorError> {
        let base = self
            .base_url
            .as_ref()
            .ok_or_else(|| ConnectorError::source("Tempo source is not configured"))?;
        require_label(&self.label_allowlist, "rocketmq.cluster")?;
        require_label(&self.label_allowlist, "topic")?;
        validate_identifier(context.external_cluster, "cluster")?;
        validate_identifier(topic, "topic")?;
        if context.time_range_end > chrono::Utc::now() {
            return Err(ConnectorError::source("send stage window has not closed"));
        }
        let from_ns = context.time_range_start.timestamp_nanos_opt().ok_or_else(malformed)?;
        let to_ns = context.time_range_end.timestamp_nanos_opt().ok_or_else(malformed)?;
        if topic == "other" || max_rows == 0 {
            return Err(ConnectorError::source("exact-topic send stage query is unavailable"));
        }
        let tenant = context.tenant_id.to_string();
        let query = format!(
            r#"{{ resource.rocketmq.sre.tenant = "{tenant}" && resource.rocketmq.cluster = "{}" && span:name = "rocketmq.send.stage" && span.rocketmq.send.topic = "{topic}" && span.rocketmq.send.outcome != nil }} | select(resource.rocketmq.sre.tenant, resource.rocketmq.cluster, span.rocketmq.send.topic, span.rocketmq.send.stage, span.rocketmq.send.root_sampling_ppm, span.rocketmq.send.outcome, span:parentID)"#,
            context.external_cluster
        );
        let span_limit = max_rows.min(MAX_SPANS);
        let trace_limit = span_limit.min(MAX_TRACES);
        let per_trace = span_limit / trace_limit;
        let url = base.join("api/search").map_err(ConnectorError::configuration_source)?;
        let request = self.client.get(url).header("X-Scope-OrgID", &tenant).query(&[
            ("q", query),
            ("start", context.time_range_start.timestamp().to_string()),
            ("end", context.time_range_end.timestamp().saturating_add(1).to_string()),
            ("limit", trace_limit.to_string()),
            ("spss", per_trace.to_string()),
        ]);
        let response = bounded_future(context.deadline, context.cancel, async {
            request.send().await.map_err(ConnectorError::source_error)
        })
        .await?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(ConnectorError::source("Tempo stage search was unsuccessful"));
        }
        let body = bounded_response(response, max_bytes, context.deadline, context.cancel).await?;
        let data = parse_json(&body)?;
        let empty = Vec::new();
        let traces = match data.get("traces") {
            Some(v) => v.as_array().ok_or_else(malformed)?,
            None if data["metrics"].is_object() => &empty,
            None => return Err(malformed()),
        };
        if traces.len() > trace_limit {
            return Err(malformed());
        }
        let mut rows = Vec::new();
        let mut oldest_end: Option<i64> = None;
        let mut seen = BTreeSet::new();
        let jobs = data["metrics"]["completedJobs"]
            .as_u64()
            .zip(data["metrics"]["totalJobs"].as_u64());
        let mut clipped = traces.len() == trace_limit || jobs.is_none_or(|(completed, total)| completed != total);
        let mut ordered: Vec<_> = traces.iter().collect();
        ordered.sort_by_key(|trace| trace["traceID"].as_str());
        for (trace_index, trace) in ordered.into_iter().enumerate() {
            let id = trace["traceID"]
                .as_str()
                .filter(|s| valid_id(s, 32))
                .ok_or_else(malformed)?;
            if !seen.insert(id) {
                return Err(malformed());
            }
            let set = &trace["spanSet"];
            let spans = set["spans"].as_array().ok_or_else(malformed)?;
            if spans.len() > per_trace {
                return Err(malformed());
            }
            clipped |= set["matched"].as_u64().is_none_or(|n| n > spans.len() as u64);
            let mut scoped = BTreeMap::new();
            for span in spans {
                let row = read_span(span, &tenant, context.external_cluster, topic)?;
                if row.start < from_ns || row.end > to_ns {
                    clipped = true;
                    continue;
                }
                if scoped.insert(row.id, row).is_some() {
                    return Err(malformed());
                }
            }
            let remaining = span_limit.saturating_sub(rows.len());
            clipped |= scoped.len() > remaining;
            let ordinals: BTreeMap<_, _> = scoped
                .keys()
                .take(remaining)
                .enumerate()
                .map(|(n, id)| (*id, n + 1))
                .collect();
            for (id, row) in scoped {
                if rows.len() == span_limit {
                    clipped = true;
                    break;
                }
                oldest_end = Some(oldest_end.map_or(row.end, |old| old.min(row.end)));
                rows.push(json!({
                    "trace":trace_index+1, "span":ordinals[id], "parent":row.parent.and_then(|p|ordinals.get(p)),
                    "stage":row.stage, "outcome":row.outcome, "root_sampling_ppm":row.ppm,
                    "start_ns":row.start.to_string(), "end_ns":row.end.to_string(),
                }));
            }
        }
        let now = chrono::Utc::now();
        let content = json!({
            "observation_schema":"rocketmq.send-stage-samples.v1", "unit":"ns", "coverage":"sampled",
            "tenant_id":context.tenant_id, "cluster_id":context.cluster_id, "topic":topic,
            "window_start":context.time_range_start, "window_end":context.time_range_end,
            "search_clipped":clipped, "samples":rows,
        });
        let mut out = SourceOutput::available(content, now).with_exposure(EvidenceExposure::TempoApi);
        if let (Some(last), Some(now_ns)) = (oldest_end, now.timestamp_nanos_opt()) {
            out.freshness_seconds = u64::try_from(now_ns.saturating_sub(last))
                .unwrap_or_default()
                .div_ceil(1_000_000_000);
        }
        out.partial = true;
        out.coverage = CoverageStatus::Partial;
        out.sensitivity = Sensitivity::Confidential;
        Ok(out)
    }
}

struct ScopedSpan<'a> {
    id: &'a str,
    parent: Option<&'a str>,
    stage: &'a str,
    outcome: &'a str,
    ppm: u32,
    start: i64,
    end: i64,
}

fn read_span<'a>(span: &'a Value, tenant: &str, cluster: &str, topic: &str) -> Result<ScopedSpan<'a>, ConnectorError> {
    let get = |name: &str| {
        span["attributes"]
            .as_array()?
            .iter()
            .find(|attr| attr["key"] == name)
            .map(|v| &v["value"])
    };
    let value = |name: &str| get(name)?.get("stringValue")?.as_str();
    if span["name"] != "rocketmq.send.stage"
        || value("rocketmq.sre.tenant") != Some(tenant)
        || value("rocketmq.cluster") != Some(cluster)
        || value("rocketmq.send.topic") != Some(topic)
    {
        return Err(malformed());
    }
    let id = span["spanID"]
        .as_str()
        .filter(|s| valid_id(s, 16))
        .ok_or_else(malformed)?;
    let parent = value("span:parentID").filter(|s| valid_id(s, 16));
    let stage = value("rocketmq.send.stage")
        .filter(|v| matches!(*v, "producer_sync" | "proxy_forward"))
        .ok_or_else(malformed)?;
    let outcome = value("rocketmq.send.outcome")
        .filter(|v| matches!(*v, "completed" | "error" | "timeout"))
        .ok_or_else(malformed)?;
    let ppm = get("rocketmq.send.root_sampling_ppm")
        .and_then(|v| v["intValue"].as_str())
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|n| *n <= 1_000_000)
        .ok_or_else(malformed)?;
    let integer = |key: &str| span[key].as_str()?.parse::<i64>().ok();
    let start = integer("startTimeUnixNano").ok_or_else(malformed)?;
    // The protobuf JSON encoding elides the default zero duration.
    let duration = if span.get("durationNanos").is_none() {
        0
    } else {
        integer("durationNanos").ok_or_else(malformed)?
    };
    let end = start
        .checked_add(duration)
        .filter(|end| *end >= start)
        .ok_or_else(malformed)?;
    Ok(ScopedSpan {
        id,
        parent,
        stage,
        outcome,
        ppm,
        start,
        end,
    })
}

fn malformed() -> ConnectorError {
    ConnectorError::source("Tempo stage search returned inconsistent scoped samples")
}
fn valid_id(s: &str, digits: usize) -> bool {
    s.len() == digits
        && s.bytes().all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
        && s.bytes().any(|c| c != b'0')
}
