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

//! Only a verified reply supplies a deadline. Never infer it from a local
//! clock and TTL, or from a later observation of the current logger.

use chrono::Datelike;

use super::*;
use crate::next::plan::Digest as PlanDigest;

#[derive(Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LogLevelReceipt {
    expires_at_millis: Option<u64>,
    checksum: String,
}

fn timestamp(millis: u64) -> Option<DateTime<Utc>> {
    let expiry = DateTime::from_timestamp_millis(i64::try_from(millis).ok()?)?;
    (millis != 0 && expiry.year() <= 9999).then_some(expiry)
}

impl LogLevelReceipt {
    pub(super) fn new(
        intent_sha256: &str,
        finished: DateTime<Utc>,
        outcome: Outcome,
        expires_at_millis: Option<u64>,
    ) -> Option<Self> {
        match outcome {
            Outcome::Verified => {
                timestamp(expires_at_millis?)?;
            }
            Outcome::Failed | Outcome::Unknown | Outcome::Unchanged | Outcome::NotAttempted => {
                if expires_at_millis.is_some() {
                    return None;
                }
            }
        }
        // Catch inconsistent edits to the outcome or deadline. This local
        // consistency check carries no authority to contact the Broker.
        let digest = PlanDigest::of(&(
            "log-level-receipt/v1",
            intent_sha256,
            finished,
            outcome,
            expires_at_millis,
        ))
        .ok()?;
        Some(Self {
            expires_at_millis,
            checksum: digest.full().to_owned(),
        })
    }
}

impl Receipt {
    pub(super) fn valid_log_level(&self, plan: &RecordedPlan) -> bool {
        let Some(action) = plan.log_level_action() else {
            return self.log_level.is_none();
        };
        let (Some(proof), Some(result)) = (&self.log_level, self.brokers.get(&action.broker)) else {
            return false;
        };
        result.version.is_none()
            && LogLevelReceipt::new(
                &self.intent_sha256,
                self.finished,
                result.outcome,
                proof.expires_at_millis,
            )
            .as_ref()
                == Some(proof)
    }
}

impl Entry {
    pub(super) fn log_level_expiry(&self) -> Option<DateTime<Utc>> {
        let broker = &self.intent.plan.log_level_action()?.broker;
        let receipt = self.result.as_ref()?;
        if receipt.brokers.get(broker)?.outcome != Outcome::Verified {
            return None;
        }
        timestamp(receipt.log_level.as_ref()?.expires_at_millis?)
    }
}
