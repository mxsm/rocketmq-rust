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

//! Reconstruct a saved review from live evidence. A file never supplies
//! queue targets, authorization, addresses or an executable plan.

use serde::Deserialize;

use super::{OffsetPreview, OffsetResetPreviewRequest, PlanError, Result};

// Only the issuance time and historical high-water marks cannot be read
// anew. Every byte, including the order and digest of all other fields,
// must match the original serializer after filling these values in.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Historical<'a> {
    issued_at_millis: &'a str,
    #[serde(borrow)]
    queues: Vec<HighWater<'a>>,
}

#[derive(Deserialize)]
struct HighWater<'a> {
    maximum: &'a str,
}

impl OffsetPreview {
    pub(crate) fn is_for(&self, request: &OffsetResetPreviewRequest) -> bool {
        &self.intent == request
    }

    pub(crate) fn validate_review(
        &self,
        context: &str,
        requested: &str,
        utc: &str,
        bytes: &[u8],
        now_ms: i64,
    ) -> Result<i64> {
        if !self.eligible() {
            return Err(PlanError::Invalid);
        }
        let past: Historical<'_> = serde_json::from_slice(bytes).map_err(|_| PlanError::Malformed)?;
        let issued = past.issued_at_millis.parse().map_err(|_| PlanError::Malformed)?;
        if issued > now_ms || past.queues.len() != self.rows.len() {
            return Err(PlanError::Invalid);
        }

        let mut rows = self.rows.clone();
        for (row, high) in rows.iter_mut().zip(past.queues) {
            // Growth after the review is safe only if both the original
            // position and the raw timestamp result were retained then too.
            let old = high.maximum.parse().map_err(|_| PlanError::Malformed)?;
            let lower = row.current.ok_or(PlanError::Invalid)?.max(row.raw_candidate);
            if !(lower..=row.maximum.ok_or(PlanError::Invalid)?).contains(&old) {
                return Err(PlanError::Changed);
            }
            row.maximum = Some(old);
        }
        let saved = Self {
            intent: self.intent.clone(),
            route: self.route.clone(),
            rows,
        }
        .review(context, requested, utc, issued)?;
        if saved.expires <= now_ms || saved.bytes != bytes {
            return Err(PlanError::Changed);
        }
        Ok(saved.expires)
    }
}
