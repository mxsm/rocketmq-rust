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

use super::*;
use crate::PostgresRepository;

#[tokio::test]
#[ignore = "requires isolated Docker PostgreSQL in ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_deployment_evidence_requires_scoped_independent_readback() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repository = PostgresRepository::connect(&url, 2).await.unwrap();
    let mut tx = repository.pool.begin().await.unwrap();
    sqlx::raw_sql(include_str!("test_data.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();
    let (tenant, cluster, opened): (Uuid, Uuid, DateTime<Utc>) =
        sqlx::query_as("SELECT tenant, cluster, opened FROM deployment_fixture")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    let rows = sqlx::query_as::<_, DeploymentEvidence>(include_str!("../deployments.sql"))
        .bind(tenant)
        .bind(cluster)
        .bind("broker/main")
        .bind(opened - Duration::hours(4))
        .bind(opened + Duration::hours(1))
        .bind(opened)
        .bind(25_i64)
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    assert_eq!(rows.len(), 5);
    let find = |byte: char| rows.iter().find(|row| row.artifact.ends_with(byte)).unwrap();
    let changed = find('b');
    assert_eq!(changed.assessment, "target_change_observed");
    assert_eq!(changed.resource.as_deref(), Some("broker/main"));
    assert_eq!(changed.peer_resource.as_deref(), Some("broker/peer"));
    assert!(changed.same_rollout);
    assert_eq!(changed.run_id.as_deref(), Some("71"));
    assert!(changed.observation_id.is_some() && changed.previous_at.is_some());
    assert_eq!(find('c').assessment, "deployment_unverified");
    assert_eq!(find('d').assessment, "other_resource");
    assert_eq!(find('e').assessment, "deployment_unverified");
    assert_eq!(find('f').assessment, "after_case_opened");
    assert!(find('e').observation_id.is_none());
    tx.rollback().await.unwrap();
}
