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
use serde_json::json;

fn mapping() -> Mapping {
    Mapping {
        id: Uuid::new_v4(),
        revision: 2,
        tenant_id: Uuid::new_v4(),
        cluster_id: Uuid::new_v4(),
        resource: "deployment/proxy".into(),
        environment: "test".into(),
        repository_id: 10,
        repository: "sre/demo".into(),
        workflow_id: 20,
        workflow_path: ".github/workflows/test.yml".into(),
        branch: "main".into(),
        trigger: "push".into(),
        secret_reference: "env:DISPOSABLE".into(),
    }
}
fn payload(m: &Mapping, phase: &str, attempt: i32, result: Option<&str>, time: DateTime<Utc>) -> Payload {
    let r = json!({"id":m.repository_id,"full_name":m.repository});
    serde_json::from_value(json!({"repository":r,"workflow":{"id":m.workflow_id,"path":m.workflow_path},"action":phase,
        "workflow_run":{"id":30,"workflow_id":m.workflow_id,"run_attempt":attempt,"status":phase,"conclusion":result,
        "repository":r,"head_repository":r,"head_branch":m.branch,"head_sha":"1".repeat(40),"event":m.trigger,"updated_at":time}})).unwrap()
}
#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL pointing to Docker PostgreSQL"]
async fn postgres_github_workflow_deduplicates_and_preserves_terminal_conflicts() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repo = PostgresRepository::connect(&url, 5).await.unwrap();
    let m = mapping();
    let now = Utc::now();
    let success = payload(&m, "completed", 2, Some("success"), now);
    let delivery = Uuid::new_v4();
    sqlx::query("INSERT INTO clusters(id,tenant_id,external_cluster_key,environment,region,rocketmq_version,deployment_mode,owner_name,onboarding_state)
        VALUES($1,$2,$3,'test','local','test','test','test','ready_read_only')")
        .bind(m.cluster_id).bind(m.tenant_id.to_string()).bind(m.cluster_id.to_string()).execute(&repo.pool).await.unwrap();
    let raw = digest(b"successful terminal fixture");
    let (a, b) = tokio::join!(
        persist(&repo, &m, delivery, &success, &raw),
        persist(&repo, &m, delivery, &success, &raw)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.observation_id, b.observation_id);
    assert_ne!(a.duplicate, b.duplicate);
    assert!(persist(&repo, &m, Uuid::new_v4(), &success, &raw).await.is_err());
    assert!(
        persist(&repo, &m, Uuid::new_v4(), &success, &digest(b"changed unused data"))
            .await
            .is_err()
    );
    let failed = payload(&m, "completed", 2, Some("failure"), now);
    assert!(
        persist(&repo, &m, delivery, &failed, &digest(b"conflicting header"))
            .await
            .is_err()
    );
    let old = payload(&m, "in_progress", 1, None, now + chrono::Duration::seconds(1));
    persist(&repo, &m, Uuid::new_v4(), &old, &digest(b"old attempt"))
        .await
        .unwrap();
    let read = || async {
        sqlx::query_as::<_, super::super::history::RunObservation>(include_str!("../history.sql"))
            .bind(m.tenant_id)
            .bind(m.cluster_id)
            .bind(&m.resource)
            .bind(now - chrono::Duration::minutes(1))
            .bind(now + chrono::Duration::minutes(1))
            .bind(2_i64)
            .fetch_one(&repo.pool)
            .await
            .unwrap()
    };
    let snapshot = serde_json::to_value(read().await).unwrap();
    assert_eq!(snapshot["run_attempt"], 2);
    assert_eq!(snapshot["conclusion"], "success");
    persist(&repo, &m, Uuid::new_v4(), &failed, &digest(b"conflicting terminal"))
        .await
        .unwrap();
    let snapshot = serde_json::to_value(read().await).unwrap();
    assert_eq!(snapshot["lifecycle"], "conflict");
    assert!(snapshot["conclusion"].is_null());
    let mut foreign = payload(&m, "in_progress", 1, None, now);
    foreign.workflow_run.head_repository.id += 1;
    assert!(validate(&m, &foreign).is_err());
}
