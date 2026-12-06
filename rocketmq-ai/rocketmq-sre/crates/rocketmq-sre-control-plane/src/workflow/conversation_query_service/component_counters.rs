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
use rocketmq_observability::ComponentCounters;
use rocketmq_sre_contracts::{
    ConversationQueryIntent, CoverageStatus, EvidenceContent, EvidenceExposure, EvidenceSnapshot,
};

pub(super) fn answer(intent: &ConversationQueryIntent, evidence: &EvidenceSnapshot) -> (String, bool) {
    let (name, component) = match intent.resource.as_str() {
        "proxy/diagnostics" => ("Proxy", "proxy"),
        "remoting/diagnostics" => ("Broker outbound Remoting", "broker"),
        _ => return ("The requested component resource is unsupported.".into(), true),
    };
    let gap = |reason: &str| (format!("{name} process counters: {reason}."), true);
    let EvidenceContent::Inline(value) = &evidence.content else {
        return gap("the observation body is unavailable");
    };
    if evidence.source != "runtime"
        || evidence.resource != intent.resource
        || evidence.exposure != EvidenceExposure::RuntimeDiagnostics
        || value["schema_version"] != "rocketmq.sre-component-counters.v1"
        || value["component"] != component
        || value["tenant_id"] != evidence.tenant_id.to_string()
        || value["cluster_id"] != evidence.cluster_id.to_string()
        || value["window"]["start"]
            .as_str()
            .and_then(|v| v.parse::<DateTime<Utc>>().ok())
            != Some(evidence.time_range.start)
        || value["window"]["end"]
            .as_str()
            .and_then(|v| v.parse::<DateTime<Utc>>().ok())
            != Some(evidence.time_range.end)
    {
        return gap("the observation could not be verified");
    }
    if value["coverage"] != "available"
        && (evidence.coverage != CoverageStatus::Missing
            || value.get("current").is_some_and(|current| !current.is_null())
            || value.get("generation").is_some_and(|generation| !generation.is_null()))
    {
        return gap("the observation could not be verified");
    }
    match value["coverage"].as_str() {
        Some("unsupported") => return gap("the installed component does not support this read"),
        Some("unavailable") => return gap("the component observation is unavailable"),
        Some("not_configured") => return gap("the protected component endpoint is not configured"),
        Some("superseded_generation") => return gap("the observation belongs to a superseded component generation"),
        Some("available") if matches!(evidence.coverage, CoverageStatus::Available | CoverageStatus::Partial) => {}
        _ => return gap("the observation could not be verified"),
    }
    let current = &value["current"];
    let observed_at = current["observed_at"]
        .as_str()
        .and_then(|v| v.parse::<DateTime<Utc>>().ok());
    if observed_at != Some(evidence.observed_at)
        || value["generation"]
            .as_str()
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
            .is_none()
    {
        return gap("the observation could not be verified");
    }
    let Ok(counters) = serde_json::from_value::<ComponentCounters>(current.clone()) else {
        return gap("the counter fields are incomplete");
    };
    let fields = match (component, counters) {
        (
            "proxy",
            ComponentCounters::Proxy {
                receipt_handles,
                prepared_transactions,
                sessions,
                admission_open,
                rpc_in_flight,
            },
        ) => format!(
            "receipt handles {receipt_handles}, prepared transactions {prepared_transactions}, sessions {sessions}, admission open {admission_open}, RPCs in flight {rpc_in_flight}"
        ),
        (
            "broker",
            ComponentCounters::BrokerRemoting {
                pending_requests,
                pending_bytes,
                rejected_requests,
                connections,
                connecting,
                configured_name_servers,
                healthy_name_servers,
                probing_name_servers,
                open_circuits,
            },
        ) => format!(
            "pending requests {pending_requests}, pending bytes {pending_bytes}, rejected requests {rejected_requests}, connections {connections}, connecting {connecting}, configured NameServers {configured_name_servers}, healthy {healthy_name_servers}, probing {probing_name_servers}, open circuits {open_circuits}"
        ),
        _ => return gap("the counter fields do not match this component"),
    };
    (
        format!(
            "{name} process counters observed at {} UTC: {fields}.",
            evidence.observed_at.format("%Y-%m-%d %H:%M:%S%.f")
        ),
        evidence.partial,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow::conversation_query::{deterministic_intent, diagnostic_pack_for_intent};
    use rocketmq_sre_contracts::{
        ClusterId, CorrelationId, EvidenceQuery, QueryId, TenantId, TimeRange, current_evidence_schema,
    };
    use serde_json::json;

    #[test]
    fn protected_counter_queries_summarize_only_the_requested_component_and_observed_values() {
        let at = Utc::now();
        for (target, component, fields, expected) in [
            (
                "proxy",
                "proxy",
                json!({"kind":"proxy","receipt_handles":0,"prepared_transactions":0,"sessions":0,"admission_open":true,"rpc_in_flight":0}),
                "receipt handles 0",
            ),
            (
                "remoting",
                "broker",
                json!({"kind":"broker_remoting","pending_requests":3,"pending_bytes":96,"rejected_requests":1,"connections":2,"connecting":0,"configured_name_servers":2,"healthy_name_servers":1,"probing_name_servers":0,"open_circuits":1}),
                "open circuits 1",
            ),
        ] {
            let intent = deterministic_intent(
                "inspect process counters",
                Some(&format!("{target}/diagnostics")),
                Some(300),
            )
            .unwrap()
            .unwrap();
            assert!(diagnostic_pack_for_intent(&intent).is_none());
            let q = EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id: TenantId::new(),
                cluster_id: ClusterId::new(),
                source: intent.source.clone(),
                resource: intent.resource.clone(),
                time_range: TimeRange::new(at - chrono::Duration::seconds(300), at).unwrap(),
            };
            let mut current = fields;
            current["observed_at"] = json!(at);
            current["unexpected"] = json!("must-never-appear");
            let content = json!({"schema_version":"rocketmq.sre-component-counters.v1","coverage":"available","component":component,"tenant_id":q.tenant_id,"cluster_id":q.cluster_id,"window":q.time_range,"generation":uuid::Uuid::new_v4(),"current":current});
            let mut evidence =
                EvidenceSnapshot::capture(q, current_evidence_schema(), at, EvidenceContent::Inline(content)).unwrap();
            evidence.exposure = EvidenceExposure::RuntimeDiagnostics;
            let (text, partial) = answer(&intent, &evidence);
            assert!(
                !partial && text.contains(expected) && !text.contains("must-never-appear"),
                "{text}"
            );
            let EvidenceContent::Inline(body) = &mut evidence.content else {
                unreachable!()
            };
            body["coverage"] = json!("unsupported");
            body.as_object_mut().unwrap().remove("current");
            body.as_object_mut().unwrap().remove("generation");
            evidence.partial = true;
            evidence.coverage = CoverageStatus::Missing;
            let (text, partial) = answer(&intent, &evidence);
            assert!(partial && text.contains("does not support") && !text.contains(expected));
            evidence.exposure = EvidenceExposure::Unknown;
            assert!(answer(&intent, &evidence).0.contains("could not be verified"));
        }
    }
}
