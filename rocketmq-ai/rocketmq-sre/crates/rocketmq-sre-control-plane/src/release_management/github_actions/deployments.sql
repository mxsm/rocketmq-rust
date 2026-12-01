-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

WITH candidates AS (
    SELECT id, target_id, event_kind, occurred_at,
           CASE WHEN event_kind = 'gitops_snapshot' THEN payload #>> '{payload,desired_image_digest}'
                ELSE payload #>> '{payload,artifact_digest}' END AS artifact,
           payload #>> '{payload,commit_sha}' AS commit_sha,
           payload #>> '{payload,repository_ref}' AS repository_ref
    FROM enterprise_integration_events
    WHERE tenant_id = $1 AND cluster_id = $2 AND signature_verified
      AND occurred_at BETWEEN $4 AND $5
      AND event_kind IN ('gitops_snapshot','release_started','release_canary','release_promoted','release_rolled_back')
), bounded AS (
    SELECT * FROM candidates WHERE artifact ~ '^sha256:[a-fA-F0-9]{64}$'
    ORDER BY occurred_at DESC, id DESC LIMIT $7
)
SELECT c.id AS event_id, c.target_id, c.event_kind, c.occurred_at, lower(c.artifact) AS artifact,
       w.repository, w.run_id::text AS run_id, w.run_attempt, w.head_sha,
       d.id AS observation_id, d.resource, d.observed_at, d.previous_at, d.previous_digest,
       CASE WHEN d.id IS NULL THEN 'deployment_unverified'
            WHEN d.resource <> $3 THEN 'other_resource'
            WHEN d.observed_at > $6 THEN 'after_case_opened'
            WHEN EXISTS (
                SELECT 1 FROM deployment_resource_observations newer
                WHERE newer.tenant_id=$1 AND newer.cluster_id=$2 AND newer.resource=$3 AND newer.id<>d.id
                  AND newer.observed_at BETWEEN d.observed_at AND $6 AND lower(newer.image_digest)<>lower(c.artifact)
            ) THEN 'different_image_observed'
            WHEN d.previous_digest IS NULL THEN 'no_baseline'
            WHEN lower(d.previous_digest) = lower(c.artifact) THEN 'already_running'
            WHEN d.previous_at < $4 THEN 'baseline_outside_window'
            ELSE 'target_change_observed' END AS assessment,
       p.id AS peer_id, p.resource AS peer_resource, p.observed_at AS peer_at,
       COALESCE(d.rollout_id = p.rollout_id, false) AS same_rollout
FROM bounded c
LEFT JOIN LATERAL (
    SELECT g.repository, g.run_id, g.run_attempt, g.head_sha
    FROM github_workflow_observations g
    WHERE g.tenant_id=$1 AND g.cluster_id=$2 AND g.resource=$3 AND g.source_at BETWEEN $4 AND $5
      AND g.head_sha=lower(c.commit_sha) AND c.repository_ref IN (g.repository, 'https://github.com/'||g.repository)
    ORDER BY g.source_at DESC, g.run_attempt DESC, g.id DESC LIMIT 1
) w ON true
LEFT JOIN LATERAL (
    SELECT o.* FROM deployment_resource_observations o
    WHERE o.tenant_id=$1 AND o.cluster_id=$2 AND lower(o.image_digest)=lower(c.artifact)
      AND o.observed_at BETWEEN c.occurred_at AND $5
    ORDER BY (o.resource=$3) DESC, (o.observed_at <= $6) DESC,
             (o.previous_digest IS NOT NULL AND lower(o.previous_digest) <> lower(o.image_digest)
               AND o.previous_at >= $4) DESC, o.observed_at ASC, o.id ASC LIMIT 1
) d ON true
LEFT JOIN LATERAL (
    SELECT o.id, o.resource, o.observed_at, o.rollout_id
    FROM deployment_resource_observations o
    WHERE d.resource=$3 AND o.tenant_id=$1 AND o.cluster_id=$2 AND o.resource<>$3
      AND lower(o.image_digest)=lower(c.artifact) AND o.health='healthy' AND o.observed_at BETWEEN d.observed_at AND $5
      AND NOT EXISTS (
          SELECT 1 FROM deployment_resource_observations later
          WHERE later.tenant_id=o.tenant_id AND later.cluster_id=o.cluster_id AND later.resource=o.resource
            AND later.id<>o.id AND later.observed_at BETWEEN o.observed_at AND $5
            AND (later.health<>'healthy' OR lower(later.image_digest)<>lower(o.image_digest))
      )
    ORDER BY COALESCE(d.rollout_id=o.rollout_id,false) DESC, o.observed_at DESC, o.id DESC LIMIT 1
) p ON true
ORDER BY c.occurred_at DESC, c.id DESC;
