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
use crate::alerting::{model::AlertmanagerWebhook, service::normalize_alertmanager};

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_lag_pair_does_not_correlate_through_a_shared_topic() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repository = PostgresRepository::connect(&url, 4).await.unwrap();
    let tenant_id = TenantId::new();
    let cluster_id = ClusterId::new();
    insert_test_cluster(&repository, tenant_id, cluster_id).await;
    insert_test_topology(&repository, tenant_id, cluster_id).await;
    let auth = AuthContext {
        tenant_id,
        subject: "lag-test".into(),
        clusters: [cluster_id].into(),
        roles: BTreeSet::new(),
    };
    let starts = Utc::now();
    let mut bindings = Vec::new();
    let mut events = Vec::new();
    for labels in [
        serde_json::json!({"alertname":"ConsumerLag","consumer_group":"billing","topic":"orders"}),
        serde_json::json!({"alertname":"ConsumerLag","consumer_group":"search","topic":"orders"}),
        serde_json::json!({"alertname":"ConsumerLag","resource_kind":"consumer_group","resource_key":"billing/orders"}),
    ] {
        let input: AlertmanagerWebhook = serde_json::from_value(serde_json::json!({
            "version":"4","clusterId":cluster_id,"status":"firing",
            "alerts":[{"labels":labels, "status":"firing","startsAt":starts}]
        }))
        .unwrap();
        input.validate().unwrap();
        let event = normalize_alertmanager(&auth, &input, &input.alerts[0], starts).unwrap();
        let alert = AlertEventId::from_uuid(repository.store_alert(&event).await.unwrap());
        let result = repository
            .correlate_alert(&auth, &event, alert, CorrelationId::new(), "http://localhost:3004")
            .await
            .unwrap();
        assert_eq!(result.occurrence_count, 1);
        events.push(event);
        bindings.push((alert, result.incident_id));
    }
    assert_ne!(bindings[0].0, bindings[1].0);
    assert_ne!(bindings[0].1, bindings[1].1);
    assert_eq!(bindings[0], bindings[2]);
    // A reused upstream fingerprint must never move an existing pair.
    let mut conflict = events[1].clone();
    conflict.source_event_id.clone_from(&events[0].source_event_id);
    conflict.id = events[0].id;
    assert_eq!(
        repository.store_alert(&conflict).await.unwrap_err().code(),
        "conflicting_alert_target"
    );
}
