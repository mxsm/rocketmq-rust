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

use std::collections::BTreeSet;

use chrono::{Duration, Utc};
use rocketmq_sre_contracts::{
    ClusterId, HandoffEventKind, HandoffNotes, IncidentHandoffCommand, IncidentId, NotificationTargetId, TenantId,
};
use uuid::Uuid;

use super::OperatorWorkbenchService;
use crate::PostgresRepository;
use crate::auth::AuthContext;

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_handoff_restores_revisions_and_serializes_named_acceptance() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let db = PostgresRepository::connect(&url, 4).await.unwrap();
    let service = OperatorWorkbenchService::new(db.clone());
    let cluster = ClusterId::new();
    let tenant = TenantId::new();
    let incident = IncidentId::new();
    sqlx::query(
        "INSERT INTO clusters (id, tenant_id, external_cluster_key, environment, region, rocketmq_version,
        deployment_mode, owner_name, requested_access_profile, effective_access_profile, onboarding_state)
        VALUES ($1,$2,$3,'test','local','test','test','day','read_only','read_only','ready_read_only')",
    )
    .bind(cluster.as_uuid())
    .bind(tenant.to_string())
    .bind(cluster.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO sre_incidents (id,tenant_id,cluster_id,title,status,created_by_subject,created_at,
        updated_at,acknowledged_by,acknowledged_at,symptom_family,fingerprint,sla_ack_due_at,sla_resolve_due_at)
        VALUES ($1,$2,$3,'handoff','new','day',now(),now(),'first-responder',now(),'test','handoff',now(),now())",
    )
    .bind(incident.as_uuid())
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO postmortems (id,tenant_id,cluster_id,incident_id,status,created_by,created_at,updated_at)
        VALUES ($1,$2,$3,$4,'draft','day',now(),now())",
    )
    .bind(Uuid::new_v4())
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .bind(incident.as_uuid())
    .execute(&db.pool)
    .await
    .unwrap();
    let target = NotificationTargetId::new();
    sqlx::query(
        "INSERT INTO notification_targets (id,tenant_id,cluster_id,name,channel,endpoint,created_at,updated_at)
        VALUES ($1,$2,$3,'on-call','signed_webhook','http://receiver.invalid',now(),now())",
    )
    .bind(target.as_uuid())
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .execute(&db.pool)
    .await
    .unwrap();
    let day = AuthContext {
        subject: "day".into(),
        tenant_id: tenant,
        clusters: BTreeSet::from([cluster]),
        roles: BTreeSet::from(["operator".into()]),
    };
    let night = AuthContext {
        subject: "night".into(),
        ..day.clone()
    };
    let viewer = AuthContext {
        roles: BTreeSet::from(["viewer".into()]),
        ..night.clone()
    };
    let empty = service.incident_handoffs(&day, incident, None).await.unwrap();
    assert!(empty.current_basis.is_none());
    assert_eq!(empty.notification_targets[0].id, target);

    let evidence = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO evidence_snapshots (id,query_id,correlation_id,tenant_id,cluster_id,incident_id,schema_family,schema_major,
          schema_minor,source,resource,time_range_start,time_range_end,observed_at,collected_at,freshness_seconds,coverage,
          sensitivity,partial,inline_content,content_hash,query_hash,content_digest)
         VALUES ($1,$1,$1,$2,$3,$4,'test',1,0,'test','test',now()-interval '1 minute',now(),now(),now(),0,'full',
          'internal',false,'{}','sha256:'||repeat('a',64),'sha256:'||repeat('b',64),'sha256:'||repeat('a',64))")
        .bind(evidence).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(incident.as_uuid()).execute(&db.pool).await.unwrap();
    let revision = Uuid::new_v4();
    sqlx::query("INSERT INTO diagnosis_revisions (id,incident_id,revision,status,rule_result,hypotheses,evidence_ids,partial,created_at)
        VALUES ($1,$2,1,'inconclusive','{}','[]',ARRAY[$3::uuid,$4::uuid],true,now())")
        .bind(revision).bind(incident.as_uuid()).bind(Uuid::new_v4()).bind(evidence).execute(&db.pool).await.unwrap();
    let notes = HandoffNotes {
        owner: night.subject.clone(),
        next_check_at: Utc::now() + Duration::hours(1),
        open_questions: "Does replication lag persist?\nCheck the next window.".into(),
        ruled_out: "Disk exhaustion".into(),
    };
    let handoff = Uuid::new_v4();
    let create = |base| IncidentHandoffCommand::Create {
        event_id: handoff,
        expected_revision_id: base,
        notes: notes.clone(),
        notification_target_id: Some(target),
    };
    assert_eq!(
        service
            .apply_handoff(&day, incident, &create(None))
            .await
            .unwrap_err()
            .code(),
        "handoff_conflict"
    );
    let created = service
        .apply_handoff(&day, incident, &create(Some(revision)))
        .await
        .unwrap();
    assert_eq!(
        created,
        service
            .apply_handoff(&day, incident, &create(Some(revision)))
            .await
            .unwrap()
    );
    let pending = service
        .shift_handoff(&night, Some(cluster))
        .await
        .unwrap()
        .assigned_transfers
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].incident_id, Some(incident));
    assert!(pending[0].deep_link.ends_with("#shift-handoffs"));
    assert!(
        service
            .shift_handoff(&day, None)
            .await
            .unwrap()
            .assigned_transfers
            .unwrap()
            .is_empty()
    );
    assert!(created.basis.as_ref().unwrap().evidence_partial);
    assert_eq!(created.basis.as_ref().unwrap().evidence_ids[0].as_uuid(), evidence);
    assert_eq!(created.basis.as_ref().unwrap().revision_id, revision);
    let outbox: (String, String, String) =
        sqlx::query_as("SELECT status,sanitized_summary,deep_link FROM notification_outbox WHERE id=$1")
            .bind(created.delivery_id.unwrap().as_uuid())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        outbox,
        (
            "pending".into(),
            "An incident shift handoff awaits review".into(),
            format!("/incidents/{incident}#shift-handoffs")
        )
    );
    let accept = || IncidentHandoffCommand::Accept {
        event_id: Uuid::new_v4(),
        handoff_id: handoff,
        expected_version: 1,
    };
    assert_eq!(
        service
            .apply_handoff(&day, incident, &accept())
            .await
            .unwrap_err()
            .code(),
        "handoff_owner_mismatch"
    );
    assert_eq!(
        service
            .apply_handoff(&viewer, incident, &accept())
            .await
            .unwrap_err()
            .code(),
        "unauthorized_scope"
    );
    let first = accept();
    let second = accept();
    let (a, b) = tokio::join!(
        service.apply_handoff(&night, incident, &first),
        service.apply_handoff(&night, incident, &second)
    );
    let (accepted, duplicate) = if a.is_ok() { (a, b) } else { (b, a) };
    let accepted = accepted.unwrap();
    assert_eq!(duplicate.unwrap_err().code(), "handoff_conflict");
    assert_eq!(accepted.accepted_by.as_deref(), Some("night"));
    let correct = IncidentHandoffCommand::Correct {
        event_id: Uuid::new_v4(),
        handoff_id: handoff,
        expected_version: 2,
        notes: HandoffNotes {
            open_questions: "Recheck in 30 minutes.".into(),
            ..notes
        },
        reason: "Replica returned.".into(),
    };
    let corrected = service.apply_handoff(&day, incident, &correct).await.unwrap();
    assert_eq!(corrected.accepted_at, accepted.accepted_at);
    assert!(
        service
            .shift_handoff(&night, None)
            .await
            .unwrap()
            .assigned_transfers
            .unwrap()
            .is_empty()
    );
    let restored = service.incident_handoffs(&night, incident, None).await.unwrap();
    assert_eq!(restored.versions, vec![corrected.clone(), accepted, created.clone()]);
    assert_eq!(restored.versions[0].kind, HandoffEventKind::Corrected);
    assert_eq!(
        service
            .incident_handoffs(&night, incident, Some(restored.versions[1].event_id))
            .await
            .unwrap()
            .versions,
        vec![created]
    );
    let revoked = AuthContext {
        clusters: BTreeSet::new(),
        ..night.clone()
    };
    assert_eq!(
        service
            .incident_handoffs(&revoked, incident, None)
            .await
            .unwrap_err()
            .code(),
        "cluster_not_allowed"
    );
    assert!(service.apply_handoff(&revoked, incident, &correct).await.is_err());
    let outsider = AuthContext {
        tenant_id: TenantId::new(),
        ..night
    };
    assert!(service.incident_handoffs(&outsider, incident, None).await.is_err());
    let untouched: (String, String, Option<Uuid>) = sqlx::query_as(
        "SELECT i.acknowledged_by,p.status,p.published_knowledge_item_id
        FROM sre_incidents i JOIN postmortems p ON p.incident_id=i.id WHERE i.id=$1",
    )
    .bind(incident.as_uuid())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(untouched, ("first-responder".into(), "draft".into(), None));
}
