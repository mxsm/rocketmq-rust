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

use sqlx::Postgres;
use sqlx::Transaction;
use sqlx::postgres::PgRow;
use uuid::Uuid;

pub(super) async fn claim(
    transaction: &mut Transaction<'_, Postgres>,
    claim_token: Uuid,
) -> Result<Option<PgRow>, sqlx::Error> {
    // Bound recovery in each transaction using the notification_outbox_claim
    // index. Other workers can recover different rows without waiting here.
    sqlx::query(
        "WITH expired AS (
            SELECT id FROM notification_outbox
            WHERE status = 'delivering' AND claimed_at < statement_timestamp() - INTERVAL '2 minutes'
            ORDER BY claimed_at LIMIT 16
            FOR NO KEY UPDATE SKIP LOCKED
         )
         UPDATE notification_outbox o
         SET status = 'retry_scheduled', target_lease = FALSE, claim_token = NULL,
             claimed_at = NULL, next_attempt_at = statement_timestamp()
         FROM expired WHERE o.id = expired.id",
    )
    .execute(&mut **transaction)
    .await?;

    // Select one due head per target before locking. A locked head skips the
    // whole target, so a later delivery cannot overtake it. NO KEY UPDATE lets
    // producers enqueue through the target foreign key while we rotate it.
    let head = sqlx::query_as::<_, (Uuid, Uuid)>(
        "SELECT t.id, o.id
         FROM notification_targets t
         CROSS JOIN LATERAL (
            SELECT q.id FROM notification_outbox q
            WHERE q.tenant_id = t.tenant_id AND q.target_id = t.id
              AND (t.cluster_id IS NULL OR t.cluster_id = q.cluster_id)
              AND q.status IN ('pending', 'retry_scheduled')
              AND COALESCE(q.next_attempt_at, q.created_at) <= statement_timestamp()
            ORDER BY COALESCE(q.next_attempt_at, q.created_at), q.created_at, q.id LIMIT 1
         ) head
         JOIN notification_outbox o ON o.id = head.id
         WHERE t.enabled AND o.status IN ('pending', 'retry_scheduled')
           AND NOT EXISTS (
              SELECT 1 FROM notification_outbox active
              WHERE active.tenant_id = t.tenant_id AND active.target_id = t.id AND active.status = 'delivering'
           )
         ORDER BY t.last_served_at NULLS FIRST, COALESCE(o.next_attempt_at, o.created_at), o.created_at, o.id, t.id
         LIMIT 1 FOR NO KEY UPDATE OF t, o SKIP LOCKED",
    )
    .fetch_optional(&mut **transaction)
    .await?;
    let Some((target_id, delivery_id)) = head else {
        return Ok(None);
    };

    // A worker may have committed between the first statement's snapshot and
    // its row locks. Recheck all active deliveries (including legacy claims)
    // under a fresh READ COMMITTED snapshot before advancing the target.
    sqlx::query(
        "WITH candidate AS (
            SELECT o.id, o.status AS previous_status, o.receipt_secret_reference AS previous_key,
                   t.channel, t.endpoint, t.secret_reference
            FROM notification_targets t
            JOIN notification_outbox o ON o.target_id = t.id AND o.tenant_id = t.tenant_id
              AND (t.cluster_id IS NULL OR t.cluster_id = o.cluster_id)
            WHERE t.id = $1 AND o.id = $2 AND t.enabled
              AND o.status IN ('pending', 'retry_scheduled')
              AND COALESCE(o.next_attempt_at, o.created_at) <= statement_timestamp()
              AND NOT EXISTS (
                 SELECT 1 FROM notification_outbox active
                 WHERE active.tenant_id = t.tenant_id AND active.target_id = t.id AND active.status = 'delivering'
              )
         ), claimed AS (
            UPDATE notification_outbox o
            SET status = 'delivering', target_lease = TRUE, claim_token = $3, claimed_at = clock_timestamp(),
                receipt_secret_reference = CASE WHEN c.channel = 'signed_webhook' THEN c.secret_reference END
            FROM candidate c WHERE o.id = c.id
            RETURNING o.id, o.target_id, o.sanitized_summary, o.deep_link, o.attempt_count, o.incident_id,
                      c.previous_status, c.previous_key, c.channel, c.endpoint, c.secret_reference
         )
         UPDATE notification_targets t SET last_served_at = clock_timestamp()
         FROM claimed WHERE t.id = claimed.target_id RETURNING claimed.*",
    )
    .bind(target_id)
    .bind(delivery_id)
    .bind(claim_token)
    .fetch_optional(&mut **transaction)
    .await
}
