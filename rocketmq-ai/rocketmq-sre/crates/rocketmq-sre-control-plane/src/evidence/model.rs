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

use std::collections::BTreeSet;

use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::EvidenceSnapshot;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::InvestigationId;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlPlaneRequestFailure;

fn validate_schema(evidence: &EvidenceSnapshot) -> Result<(), ControlPlaneRequestFailure> {
    let supported = rocketmq_sre_contracts::current_evidence_schema();
    evidence
        .schema
        .ensure_compatible(&supported.family, supported.major, &BTreeSet::new())
        .map_err(|error| match error.code() {
            rocketmq_sre_contracts::PublicErrorCode::UnsupportedSchemaFamily => ControlPlaneRequestFailure::validation(
                "unsupported_schema_family",
                "evidence schema family is unsupported",
            ),
            rocketmq_sre_contracts::PublicErrorCode::UnsupportedSchemaMajor => ControlPlaneRequestFailure::validation(
                "unsupported_schema_major",
                "evidence schema major is unsupported",
            ),
            rocketmq_sre_contracts::PublicErrorCode::MissingRequiredFeature => ControlPlaneRequestFailure::validation(
                "missing_required_feature",
                "evidence requires an unsupported feature",
            ),
            _ => ControlPlaneRequestFailure::validation("invalid_request", "evidence schema is invalid"),
        })
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct PersistEvidenceRequest {
    pub investigation_id: Option<InvestigationId>,
    pub incident_id: Option<IncidentId>,
    pub evidence: EvidenceSnapshot,
}

impl PersistEvidenceRequest {
    pub(crate) fn validate(&self) -> Result<(), ControlPlaneRequestFailure> {
        if self.investigation_id.is_none() && self.incident_id.is_none() {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "evidence must be attached to an investigation or incident",
            ));
        }
        validate_schema(&self.evidence)?;
        self.evidence.verify_content_hash().map_err(|source| {
            ControlPlaneRequestFailure::contract(crate::ControlPlaneFailure::Validation, "invalid_content_hash", source)
        })
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use rocketmq_sre_contracts::CorrelationId;
    use rocketmq_sre_contracts::EvidenceContent;
    use rocketmq_sre_contracts::EvidenceQuery;
    use rocketmq_sre_contracts::QueryId;
    use rocketmq_sre_contracts::SchemaVersion;
    use rocketmq_sre_contracts::TenantId;
    use rocketmq_sre_contracts::TimeRange;
    use serde_json::json;

    use super::*;

    fn request_with_schema(schema: SchemaVersion) -> PersistEvidenceRequest {
        let at = Utc::now();
        let query = EvidenceQuery {
            query_id: QueryId::new(),
            correlation_id: CorrelationId::new(),
            tenant_id: TenantId::new(),
            cluster_id: ClusterId::new(),
            source: "qualification".to_owned(),
            resource: "diagnostic/fixture".to_owned(),
            time_range: TimeRange::new(at, at).expect("valid time range"),
        };
        let evidence = EvidenceSnapshot::capture(query, schema, at, EvidenceContent::Inline(json!({"ok": true})))
            .expect("fixture should seal");
        PersistEvidenceRequest {
            investigation_id: Some(InvestigationId::new()),
            incident_id: None,
            evidence,
        }
    }

    #[test]
    fn persistence_rejects_unknown_schema_major() {
        let request = request_with_schema(SchemaVersion::new("rocketmq-sre.evidence", 99, 0));

        assert_eq!(request.validate().unwrap_err().code(), "unsupported_schema_major");
    }

    #[test]
    fn persistence_rejects_unknown_required_feature() {
        let request = request_with_schema(
            rocketmq_sre_contracts::current_evidence_schema().requiring(["unknown-qualification-feature"]),
        );

        assert_eq!(request.validate().unwrap_err().code(), "missing_required_feature");
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct EvidenceListQuery {
    pub cluster_id: ClusterId,
    #[serde(flatten)]
    pub target: StoredEvidenceFilter,
    pub incident_id: Option<IncidentId>,
    pub source: Option<String>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// Optional exact saved-evidence target and inclusive observation window.
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct StoredEvidenceFilter {
    pub resource: Option<String>,
    pub observed_from: Option<chrono::DateTime<chrono::Utc>>,
    pub observed_to: Option<chrono::DateTime<chrono::Utc>>,
}

impl EvidenceListQuery {
    pub(crate) fn bounded_limit(&self) -> Result<u32, ControlPlaneRequestFailure> {
        if !matches!((self.target.observed_from, self.target.observed_to), (None, None))
            && !matches!((self.target.observed_from, self.target.observed_to), (Some(a), Some(b)) if a <= b && b-a <= chrono::Duration::days(7))
        {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "supply an ordered observation window up to seven days",
            ));
        }
        if self
            .target
            .resource
            .as_ref()
            .is_some_and(|r| r.is_empty() || r.len() > 512 || r.chars().any(char::is_control))
        {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "invalid exact evidence resource",
            ));
        }
        let limit = self.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "evidence page limit must be between 1 and 200",
            ));
        }
        Ok(limit)
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct EvidencePage {
    pub items: Vec<EvidenceSnapshot>,
    pub next_cursor: Option<String>,
    pub partial: bool,
}
