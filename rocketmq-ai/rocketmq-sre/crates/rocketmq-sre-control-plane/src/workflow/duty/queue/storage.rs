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

//! Durable short-lived pages shared across API replicas. Only the storage
//! transaction takes a per-principal lock. It ends before any response.

use sha2::{Digest, Sha256};

use super::*;

type Failure = ControlPlaneRequestFailure;

fn subject(auth: &AuthContext) -> Vec<u8> {
    Sha256::digest(auth.subject.as_bytes()).to_vec()
}

fn digest(value: impl Serialize) -> Result<Vec<u8>, Failure> {
    let bytes = serde_json::to_vec(&value).map_err(Failure::configuration_source)?;
    Ok(Sha256::digest(bytes).to_vec())
}

fn grants(auth: &AuthContext) -> Result<Vec<u8>, Failure> {
    // Both are sorted sets, independent of claim order.
    digest((&auth.roles, &auth.clusters))
}

fn filters(query: &QueueQuery) -> Result<Vec<u8>, Failure> {
    // Each handle separately identifies the view, group, page size and
    // position in one immutable ordering at the stored watermark.
    digest((
        "duty-queue.v1.priority",
        query.mode,
        query.history,
        query.from,
        query.to,
        &query.resource,
        &query.status,
        &query.owner,
        &query.severity,
    ))
}

pub(super) async fn create(
    repo: &PostgresRepository,
    auth: &AuthContext,
    query: &QueueQuery,
    frozen: Frozen,
    preserve: Option<Uuid>,
) -> Result<QueuePage, Failure> {
    let handles = frozen.handles();
    let page = frozen.page(query, &handles, 0)?;
    let projection = serde_json::to_vec(&frozen).map_err(Failure::configuration_source)?;
    let owner = subject(auth);
    let mut tx = repo.pool.begin().await?;
    // Take the lock in its own statement. At READ COMMITTED, a waiting
    // writer then sees the previous writer's insertion during eviction.
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended(
            'sre:duty:' || $1::uuid::text || encode($2::bytea,'hex'), 0))",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(&owner)
    .execute(&mut *tx)
    .await?;
    // Preserve one authorized snapshot inside the usual quota. If another
    // writer evicted it during the fresh read, roll back this admission.
    let result = sqlx::query(
        "WITH evict AS (
            DELETE FROM duty_queue_snapshots
            WHERE tenant_id = $1 AND subject_hash = $2
              AND (expires_at <= statement_timestamp() OR grants_hash <> $4 OR id IN (
                SELECT id FROM duty_queue_snapshots
                WHERE tenant_id = $1 AND subject_hash = $2 AND grants_hash = $4
                  AND expires_at > statement_timestamp()
                ORDER BY (id = $12::uuid) DESC, observed_at DESC, id OFFSET $11::bigint
              ))
         )
         INSERT INTO duty_queue_snapshots
             (id, tenant_id, subject_hash, cluster_id, grants_hash, filters_hash, observed_at,
              expires_at, row_count, handles, projection)
         SELECT gen_random_uuid(), $1, $2, $3, $4, $5, $6, $7, $8, $9, $10
         WHERE $7::timestamptz > clock_timestamp()
           AND ($12::uuid IS NULL OR EXISTS (
               SELECT FROM duty_queue_snapshots WHERE id = $12 AND tenant_id = $1 AND subject_hash = $2
               AND cluster_id = $3 AND grants_hash = $4 AND filters_hash = $5 AND expires_at > clock_timestamp()
           ))",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(owner)
    .bind(query.cluster_id.as_uuid())
    .bind(grants(auth)?)
    .bind(filters(query)?)
    .bind(frozen.observed_at)
    .bind(frozen.expires_at)
    .bind(frozen.rows.len() as i32)
    .bind(&handles)
    .bind(projection)
    .bind((MAX_PER_SUBJECT - 1) as i64)
    .bind(preserve)
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 0 {
        tx.rollback().await?;
        return Err(expired());
    }
    tx.commit().await?;
    Ok(page)
}

pub(super) async fn resume(
    service: &DutyIncidents,
    auth: &AuthContext,
    query: &QueueQuery,
    cursor: &str,
) -> Result<(QueuePage, Uuid), Failure> {
    let repo = &service.repository;
    let token = pages::token(cursor)?;
    // Never look up a foreign principal's handle. Do not load the stored
    // projection if the credential or filter checks fail.
    let row = sqlx::query(
        "SELECT id, cluster_id, grants_hash = $4 AS permitted, filters_hash = $5 AS matched,
                handles, CASE WHEN cluster_id = $6 AND grants_hash = $4 AND filters_hash = $5
                                  AND expires_at > clock_timestamp()
                              THEN projection END AS projection
         FROM duty_queue_snapshots
         WHERE tenant_id = $1 AND subject_hash = $2 AND $3 = ANY(handles)",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(subject(auth))
    .bind(token)
    .bind(grants(auth)?)
    .bind(filters(query)?)
    .bind(query.cluster_id.as_uuid())
    .fetch_optional(&repo.pool)
    .await?
    .ok_or_else(expired)?;
    let id = row.try_get::<Uuid, _>("id")?;
    if !row.try_get::<bool, _>("permitted")? {
        discard(repo, id).await?;
        return Err(denied());
    }
    if row.try_get::<Uuid, _>("cluster_id")? != query.cluster_id.as_uuid() {
        return Err(denied());
    }
    if !row.try_get::<bool, _>("matched")? {
        return Err(pages::mismatch());
    }
    let Some(data) = row.try_get::<Option<&[u8]>, _>("projection")? else {
        discard(repo, id).await?;
        return Err(expired());
    };
    let snapshot: Frozen = serde_json::from_slice(data).map_err(|_| expired())?;
    let handles: Vec<Uuid> = row.try_get("handles")?;
    let index = handles.iter().position(|h| *h == token).ok_or_else(expired)?;
    if query.preserve_cursor.is_some() && index != 0 {
        return Err(pages::mismatch());
    }
    let mut page = snapshot.page(query, &handles, index)?;
    if query.compare {
        // Keep the frozen watermark and rows. A probe consumes neither a
        // snapshot slot nor new handles. Check visibility again below before
        // releasing any existing row or the change indicator.
        let current = service.freeze(auth, &snapshot.source_query(query)).await?;
        page.has_updates = Some(snapshot.has_updates(index, &current)?);
    }
    let mut incidents = Vec::new();
    let mut revisions = Vec::new();
    let mut investigations = Vec::new();
    for row in &snapshot.rows {
        if row.item.kind == "incident" {
            incidents.push(row.item.id);
            revisions.push(row.revision);
        } else {
            investigations.push(row.item.id);
        }
    }
    if !projection::check_visible(repo, auth, query.cluster_id, &incidents, &revisions, &investigations).await? {
        discard(repo, id).await?;
        return Err(denied());
    }
    // A concurrent refresh can evict this snapshot while objects are
    // reauthorized. Recheck the deadline and continued ownership at return.
    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM duty_queue_snapshots WHERE id = $1 AND expires_at > clock_timestamp())",
    )
    .bind(id)
    .fetch_one(&repo.pool)
    .await?;
    if !live {
        return Err(expired());
    }
    Ok((page, id))
}

async fn discard(repo: &PostgresRepository, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM duty_queue_snapshots WHERE id = $1")
        .bind(id)
        .execute(&repo.pool)
        .await?;
    Ok(())
}

pub(super) async fn invalidate_revoked(
    repo: &PostgresRepository,
    auth: &AuthContext,
    cluster: ClusterId,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM duty_queue_snapshots WHERE tenant_id = $1 AND subject_hash = $2 AND cluster_id = $3")
        .bind(auth.tenant_id.as_uuid())
        .bind(subject(auth))
        .bind(cluster.as_uuid())
        .execute(&repo.pool)
        .await?;
    Ok(())
}

pub(crate) async fn sweep(repo: &PostgresRepository) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "WITH victims AS (
            SELECT id FROM duty_queue_snapshots WHERE expires_at <= statement_timestamp()
            ORDER BY expires_at, id LIMIT 256 FOR UPDATE SKIP LOCKED
         )
         DELETE FROM duty_queue_snapshots s USING victims v WHERE s.id = v.id",
    )
    .execute(&repo.pool)
    .await?;
    Ok(result.rows_affected())
}
