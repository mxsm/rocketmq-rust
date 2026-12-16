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

//! Operator-only reviews. A failed preflight must never fall back to an
//! unconditional write, even if the broker does not implement the read RPC.

mod describe;
mod input;

use super::TuiAdminFacade;
use crate::state::CommandFormState;
use rocketmq_admin_core::mutation_client_adapter::{
    ChangeReviewError, MutationAdminBuilder, ReviewChange, ReviewTarget, ReviewedChange,
};
use rocketmq_admin_core::read_client_adapter::offset_plan::Blocker;
use std::future::Future;
use std::time::Duration;

pub(crate) use describe::{lines, refreshed_lines};

pub(crate) enum ReviewInput {
    Direct,
    Unsupported(&'static str),
    Supervised(ReviewTarget, ReviewChange),
}

impl TuiAdminFacade {
    pub(crate) fn review_input(&self, id: &str, form: &CommandFormState) -> rocketmq_error::Result<ReviewInput> {
        input::classify(self, id, form)
    }

    pub(crate) async fn preflight_change(
        &self,
        target: ReviewTarget,
        change: ReviewChange,
        dismissed: impl Future<Output = ()>,
    ) -> Result<ReviewedChange, &'static str> {
        let namesrv = self
            .namesrv_addr()
            .filter(|addr| !addr.trim().is_empty())
            .ok_or("Select a NameServer to compare broker state.")?;
        let mut builder = MutationAdminBuilder::new(self.client_runtime())
            .namesrv_addr(namesrv)
            .vip_channel_enabled(false);
        if self.requires_tls() {
            builder = builder.require_verified_tls();
        }
        if let Some(credentials) = self.credentials.clone() {
            builder = builder.credentials(credentials);
        }
        // The budget covers reads only. Waiting for local confirmation must
        // never convert a write or a lost acknowledgement into a timeout retry.
        let cancelled = async {
            let _ = tokio::time::timeout(Duration::from_secs(30), dismissed).await;
        };
        builder
            .review_change(self.context_scope(), target, change, cancelled)
            .await
            .map_err(|error| match error {
                ChangeReviewError::Invalid => "Invalid change. Check the target and proposed values.",
                ChangeReviewError::OutOfScope => "OUT_OF_SCOPE · Check the cluster and master identities.",
                ChangeReviewError::Unavailable => {
                    "Preflight failed. Check broker support, connectivity and permissions."
                }
                ChangeReviewError::Cancelled => "Preflight timed out or was cancelled.",
                ChangeReviewError::OffsetBlocked(blocker) => match blocker {
                    Blocker::MissingProof => "Broker did not provide verifiable offset state.",
                    Blocker::UnsupportedConditional => "Broker does not support conditional offset resets.",
                    Blocker::PendingReset => "A reset is pending. Check consumer progress before another reset.",
                    Blocker::Uncommitted => "A queue has no committed offset. Check consumer progress.",
                    Blocker::InvalidOffset => "A queue has an invalid offset.",
                    Blocker::OutsideRetention => "An offset is outside the retained range.",
                    Blocker::MissingBounds => "Broker did not supply the retained range.",
                    Blocker::UnverifiedMinimum => "Cannot verify the first retained message at this timestamp.",
                },
            })
    }
}
