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

use serde::{Deserialize, Serialize};

use crate::EvidenceId;

/// Advisory model prose and citations from a completed structured response.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CitedModelAnswer {
    pub answer: String,
    pub cited_evidence_ids: Vec<EvidenceId>,
}

impl CitedModelAnswer {
    /// Checks the production response bounds, sensitive markers and exact allowed citations.
    #[must_use]
    pub fn validate(&self, allowed_evidence_ids: &[EvidenceId]) -> bool {
        !self.answer.trim().is_empty()
            && self.answer.chars().count() <= 8_000
            && !contains_sensitive_model_output(&self.answer)
            && !self.cited_evidence_ids.is_empty()
            && self.cited_evidence_ids.len() <= 32
            && self
                .cited_evidence_ids
                .iter()
                .enumerate()
                .all(|(index, evidence_id)| !self.cited_evidence_ids[..index].contains(evidence_id))
            && self
                .cited_evidence_ids
                .iter()
                .all(|evidence_id| allowed_evidence_ids.contains(evidence_id))
    }
}

/// Detects credential markers rejected from conversation previews and final answers.
#[must_use]
pub fn contains_sensitive_model_output(value: &str) -> bool {
    let normalized = value.to_ascii_lowercase();
    [
        "token=",
        "secret=",
        "password=",
        "api_key=",
        "apikey=",
        "authorization:",
        "-----begin private key-----",
        "-----begin rsa private key-----",
    ]
    .iter()
    .any(|marker| normalized.contains(marker))
        || value
            .split(|character: char| !character.is_ascii_alphanumeric() && !matches!(character, '-' | '_'))
            .any(|word| word.starts_with("sk-") && word.len() >= 20)
}
