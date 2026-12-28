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

//! Signed callbacks and a human POST are independent from transport settlement.

use axum::body::Body;
use axum::http::Request;
use chrono::DateTime;
use tower::ServiceExt;

use super::*;

fn clock() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap()
}

pub(super) struct Callback {
    delivery: Uuid,
    payload: Value,
    observed: DateTime<Utc>,
}

impl Callback {
    pub(super) async fn before_settlement(
        db: &PostgresRepository,
        auth: &AuthContext,
        claim: &NotificationClaim,
    ) -> Self {
        let delivery = claim.delivery_id.as_uuid();
        let now = clock();
        let observed = now - chrono::Duration::seconds(2);
        let payload = json!({
            "tenant_id":auth.tenant_id, "cluster_id":auth.clusters.first().unwrap(),
            "incident_id":claim.incident_id, "delivery_id":delivery, "target_id":claim.target_id,
            "receipt_id":Uuid::new_v4(), "received_at":observed, "signed_at":now,
        });
        assert!(!submit_receipt(db, auth, delivery, &payload, true).await.unwrap());
        assert!(submit_receipt(db, auth, delivery, &payload, true).await.unwrap());
        let observed_only: bool = sqlx::query_scalar(
            "SELECT c.signed_received_at=$2 AND c.human_acknowledged_at IS NULL AND c.can_acknowledge
                    AND o.status='delivering' AND o.delivered_at IS NULL AND o.attempt_count=0
                    AND i.acknowledged_at IS NULL AND i.acknowledged_by IS NULL
             FROM notification_delivery_confirmations c JOIN notification_outbox o ON o.id=c.delivery_id
             JOIN sre_incidents i ON i.id=o.incident_id WHERE c.delivery_id=$1",
        )
        .bind(delivery)
        .bind(observed)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(observed_only);
        Self {
            delivery,
            payload,
            observed,
        }
    }

    pub(super) async fn after_settlement(self, db: &PostgresRepository, auth: &AuthContext) {
        let before: bool = sqlx::query_scalar(
            "SELECT c.signed_received_at=$2 AND c.human_acknowledged_at IS NULL AND c.can_acknowledge
                    AND o.status='delivered' AND o.attempt_count=1 AND i.acknowledged_at IS NULL
             FROM notification_delivery_confirmations c JOIN notification_outbox o ON o.id=c.delivery_id
             JOIN sre_incidents i ON i.id=o.incident_id WHERE c.delivery_id=$1",
        )
        .bind(self.delivery)
        .bind(self.observed)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(before);
        let token = Uuid::new_v4().to_string();
        let router = crate::api::public_test_router(db.clone(), token.as_str().into()).unwrap();
        let request = |subject: &str| {
            Request::post(format!(
                "/v1/notifications/deliveries/{}/acknowledgements",
                self.delivery
            ))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("x-rocketmq-tenant", auth.tenant_id.to_string())
            .header("x-rocketmq-clusters", auth.clusters.first().unwrap().to_string())
            .header("x-rocketmq-subject", subject)
            .body(Body::empty())
            .unwrap()
        };
        let earliest = clock();
        let mut acknowledged = None;
        for duplicate in [false, true] {
            let response = router.clone().oneshot(request("f6-human")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
            let result: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(result["delivery_id"], self.delivery.to_string());
            assert_eq!(result["duplicate"], duplicate);
            let at: DateTime<Utc> = serde_json::from_value(result["acknowledged_at"].clone()).unwrap();
            assert!(at >= earliest && at <= clock() && at > self.observed);
            assert_eq!(*acknowledged.get_or_insert(at), at);
        }
        let conflict = router.oneshot(request("another-operator")).await.unwrap();
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        let earlier = self.observed - chrono::Duration::seconds(4);
        let mut delayed = self.payload.clone();
        delayed["received_at"] = json!(earlier);
        delayed["receipt_id"] = json!(Uuid::new_v4());
        assert!(!submit_receipt(db, auth, self.delivery, &delayed, true).await.unwrap());
        for repeat in [&delayed, &self.payload] {
            assert!(submit_receipt(db, auth, self.delivery, repeat, true).await.unwrap());
        }
        let separate: bool = sqlx::query_scalar(
            "SELECT c.signed_received_at=$2 AND c.human_acknowledged_at=$3 AND NOT c.can_acknowledge
                    AND i.acknowledged_at=$3 AND i.acknowledged_by='f6-human'
                    AND o.status='delivered' AND o.attempt_count=1
             FROM notification_delivery_confirmations c JOIN notification_outbox o ON o.id=c.delivery_id
             JOIN sre_incidents i ON i.id=o.incident_id WHERE c.delivery_id=$1",
        )
        .bind(self.delivery)
        .bind(earlier)
        .bind(acknowledged.unwrap())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(separate);
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM notification_receiver_receipts),
                    (SELECT count(*) FROM incident_timeline WHERE event_type='notification_receiver_receipt'),
                    (SELECT count(*) FROM incident_operations WHERE operation_kind='acknowledge'),
                    (SELECT count(*) FROM incident_timeline WHERE event_type='incident_acknowledge')",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(counts, (2, 2, 1, 1));
    }
}
