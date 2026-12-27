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

use std::time::Duration;

use reqwest::StatusCode;
use rocketmq_sre_contracts::NotificationChannel;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;
use tokio::sync::Mutex;
use tokio::time::Instant;

use super::model::NotificationClaim;
use crate::ControlPlaneError;
use crate::PostgresRepository;
use crate::config::MAX_NOTIFICATION_CONCURRENCY;

const MAX_NOTIFICATION_BODY_BYTES: usize = 8 * 1024;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
const SETTLEMENT: Duration = Duration::from_secs(2);
const SCHEDULING_MARGIN: Duration = Duration::from_secs(1);
const MAX_PER_ROUND: usize = 16;

fn can_start(deadline: Instant, now: Instant) -> bool {
    deadline.saturating_duration_since(now) >= REQUEST_TIMEOUT + SETTLEMENT + SCHEDULING_MARGIN
}

#[derive(Debug)]
pub(super) enum NotificationDeliveryFailure {
    // Local failures occur before any request can leave this process.
    NotSent(&'static str),
    NotReady(&'static str),
    // A transport error gives no evidence of acceptance or rejection.
    TransportUnknown(&'static str),
    Permanent(&'static str),
    Retryable(&'static str),
}

/// Bounded transactional-outbox worker. It owns no detached tasks and is
/// driven by the control plane's scheduled task group.
#[derive(Clone)]
pub(crate) struct NotificationOutboxWorker {
    repository: PostgresRepository,
    client: reqwest::Client,
    concurrency: u8,
}

impl NotificationOutboxWorker {
    pub(crate) const ROUND_TIMEOUT: Duration = Duration::from_secs(20);

    pub(crate) fn new(repository: PostgresRepository) -> Result<Self, ControlPlaneError> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(ControlPlaneError::configuration_source)?;
        Ok(Self {
            repository,
            client,
            concurrency: MAX_NOTIFICATION_CONCURRENCY,
        })
    }

    pub(crate) fn with_concurrency(mut self, slots: u8) -> Self {
        self.concurrency = slots;
        self
    }

    #[cfg(test)]
    pub(super) async fn run_due(&self, deadline: Instant) {
        self.run_until_stopped(deadline, || false).await;
    }

    #[cfg(test)]
    pub(super) async fn run_with_clock(&self, deadline: Instant, now: impl Fn() -> Instant) {
        self.run_slot(&Mutex::new(MAX_PER_ROUND), &|| can_start(deadline, now()))
            .await;
    }

    /// The scheduler owns every slot and waits for all started sends. A stop
    /// signal only closes admission. Hard cancellation leaves durable leases
    /// for the next worker to recover after expiry.
    pub(crate) async fn run_until_stopped(&self, deadline: Instant, stopped: impl Fn() -> bool) {
        let remaining = Mutex::new(MAX_PER_ROUND);
        let admit = || !stopped() && can_start(deadline, Instant::now());
        let slot = async |index: u8| {
            if index < self.concurrency {
                self.run_slot(&remaining, &admit).await;
            }
        };
        tokio::join!(slot(0), slot(1), slot(2), slot(3));
    }

    async fn run_slot(&self, remaining: &Mutex<usize>, admit: &impl Fn() -> bool) {
        loop {
            // Serialize just the short claim transactions in this round.
            // No slot can reserve work while it waits for HTTP or settlement.
            let claim = {
                let mut left = remaining.lock().await;
                if *left == 0 || !admit() {
                    return;
                }
                match self.repository.claim_notification(admit).await {
                    Ok(Some(claim)) => {
                        *left -= 1;
                        claim
                    }
                    Ok(None) => return,
                    Err(_) => {
                        *left = 0;
                        tracing::warn!(error_class = "source_unavailable", "notification outbox claim failed");
                        return;
                    }
                }
            };
            if !admit() {
                self.release(&claim).await;
                return;
            }
            let result = match self.prepare(&claim) {
                Err(failure) => Err(failure),
                Ok(request) => {
                    if !admit() {
                        self.release(&claim).await;
                        return;
                    }
                    // From this point cancellation leaves the claim recoverable.
                    // Only the receiver's actual response can establish success.
                    self.send(request).await
                }
            };
            if self.repository.finish_notification(&claim, result).await.is_err() {
                *remaining.lock().await = 0;
                tracing::warn!(
                    delivery_id = %claim.delivery_id, target_id = %claim.target_id,
                    error_class = "source_unavailable", "notification outbox completion could not be persisted"
                );
                return;
            }
        }
    }

    async fn release(&self, claim: &NotificationClaim) {
        if self.repository.release_notification(claim).await.is_err() {
            tracing::warn!(
                delivery_id = %claim.delivery_id, target_id = %claim.target_id,
                error_class = "source_unavailable", "unsent notification could not be released"
            );
        }
    }

    fn prepare(&self, claim: &NotificationClaim) -> Result<reqwest::Request, NotificationDeliveryFailure> {
        match claim.channel {
            NotificationChannel::SignedWebhook => {}
            NotificationChannel::Email | NotificationChannel::Pager => {
                return Err(NotificationDeliveryFailure::NotSent("channel_transport_unavailable"));
            }
        }
        let endpoint =
            url::Url::parse(&claim.endpoint).map_err(|_| NotificationDeliveryFailure::NotSent("invalid_endpoint"))?;
        if !allowed_webhook_endpoint(&endpoint) {
            return Err(NotificationDeliveryFailure::NotSent("endpoint_not_allowed"));
        }
        let secret_reference = claim
            .secret_reference
            .as_deref()
            .ok_or(NotificationDeliveryFailure::NotSent("secret_reference_missing"))?;
        let secret = resolve_secret_reference(secret_reference)?;
        let payload = NotificationPayload {
            schema_version: "rocketmq-sre.notification.v1",
            delivery_id: claim.delivery_id,
            incident_id: claim.incident_id,
            summary: &claim.sanitized_summary,
            deep_link: &claim.deep_link,
        };
        let body = serde_json::to_vec(&payload)
            .map_err(|_| NotificationDeliveryFailure::NotSent("payload_encoding_failed"))?;
        if body.len() > MAX_NOTIFICATION_BODY_BYTES {
            return Err(NotificationDeliveryFailure::NotSent("payload_too_large"));
        }
        let signature = hmac_sha256(secret.as_bytes(), &body);
        self.client
            .post(endpoint)
            .header("content-type", "application/json")
            .header("x-rocketmq-sre-delivery", claim.delivery_id.to_string())
            .header("x-rocketmq-sre-signature", format!("sha256={signature}"))
            .body(body)
            .build()
            .map_err(|_| NotificationDeliveryFailure::NotSent("invalid_endpoint"))
    }

    async fn send(&self, request: reqwest::Request) -> Result<StatusCode, NotificationDeliveryFailure> {
        let status = self
            .client
            .execute(request)
            .await
            .map_err(|_| NotificationDeliveryFailure::TransportUnknown("transport_unavailable"))?
            .status();
        if status.is_success() {
            Ok(status)
        } else if status.is_redirection() {
            Err(NotificationDeliveryFailure::Permanent("remote_redirect"))
        } else if status.is_server_error()
            || matches!(
                status,
                StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
            )
        {
            Err(NotificationDeliveryFailure::Retryable("remote_unavailable"))
        } else {
            Err(NotificationDeliveryFailure::Permanent("remote_rejected"))
        }
    }
}

#[derive(Serialize)]
struct NotificationPayload<'a> {
    schema_version: &'static str,
    delivery_id: rocketmq_sre_contracts::NotificationDeliveryId,
    incident_id: rocketmq_sre_contracts::IncidentId,
    summary: &'a str,
    deep_link: &'a str,
}

fn allowed_webhook_endpoint(endpoint: &url::Url) -> bool {
    if !endpoint.username().is_empty() || endpoint.password().is_some() || endpoint.host_str().is_none() {
        return false;
    }
    if endpoint.scheme() == "https" {
        return true;
    }
    endpoint.scheme() == "http"
        && endpoint
            .host_str()
            .is_some_and(|host| matches!(host, "localhost" | "127.0.0.1" | "::1"))
}

pub(super) fn resolve_secret_reference(reference: &str) -> Result<String, NotificationDeliveryFailure> {
    let name = reference
        .strip_prefix("env:")
        .ok_or(NotificationDeliveryFailure::NotSent("unsupported_secret_reference"))?;
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(NotificationDeliveryFailure::NotSent("invalid_secret_reference"));
    }
    std::env::var(name)
        .ok()
        .filter(|secret| !secret.is_empty() && secret.len() <= 4_096)
        .ok_or(NotificationDeliveryFailure::NotReady("secret_unavailable"))
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut block = [0_u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner_pad = [0x36_u8; BLOCK_SIZE];
    let mut outer_pad = [0x5c_u8; BLOCK_SIZE];
    for index in 0..BLOCK_SIZE {
        inner_pad[index] ^= block[index];
        outer_pad[index] ^= block[index];
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(message);
    let inner_digest = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_digest);
    rocketmq_sre_contracts::encode_lower_hex(outer.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_budget_includes_the_boundary_without_rounding() {
        let start = Instant::now();
        let deadline = start + NotificationOutboxWorker::ROUND_TIMEOUT;
        assert!(can_start(deadline, start + Duration::from_secs(9)));
        assert!(!can_start(
            deadline,
            start + Duration::from_secs(9) + Duration::from_nanos(1)
        ));
        assert!(!can_start(deadline, deadline + Duration::from_secs(1)));
    }

    #[test]
    fn hmac_matches_rfc_4231_case_one() {
        assert_eq!(
            hmac_sha256(&[0x0b; 20], b"Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7".replace(' ', "")
        );
    }

    #[test]
    fn webhook_endpoint_rejects_credentials_redirect_prone_http_and_non_http_schemes() {
        assert!(allowed_webhook_endpoint(
            &url::Url::parse("https://hooks.example.test/sre").expect("url")
        ));
        assert!(allowed_webhook_endpoint(
            &url::Url::parse("http://127.0.0.1:9099/test").expect("url")
        ));
        assert!(!allowed_webhook_endpoint(
            &url::Url::parse("http://hooks.example.test/sre").expect("url")
        ));
        assert!(!allowed_webhook_endpoint(
            &url::Url::parse("https://user:pass@example.test/sre").expect("url")
        ));
    }
}
