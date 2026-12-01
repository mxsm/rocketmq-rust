-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

WITH parents AS (
    SELECT p.id
    FROM investigations p JOIN sre_incidents i ON i.id = $3
    WHERE p.tenant_id = $1 AND p.cluster_id = $2 AND i.tenant_id = $1 AND i.cluster_id = $2
      AND (p.incident_id = i.id OR p.id = i.investigation_id)
), revisions AS (
    SELECT 'incident' AS kind, d.id, i.investigation_id, NULL::uuid AS run_id,
           d.created_at, to_jsonb(d.evidence_ids) AS ids
    FROM diagnosis_revisions d JOIN sre_incidents i ON i.id = d.incident_id
    WHERE i.id = $3 AND i.tenant_id = $1 AND i.cluster_id = $2
    UNION ALL
    SELECT 'conversation', d.id, d.investigation_id, NULL::uuid, d.created_at, to_jsonb(d.evidence_ids)
    FROM investigation_diagnosis_revisions d JOIN parents p ON p.id = d.investigation_id
    WHERE d.tenant_id = $1 AND d.cluster_id = $2
    UNION ALL
    SELECT 'run', r.id, r.investigation_id, r.run_id, r.created_at, COALESCE(r.revision_snapshot->'evidence_ids', '[]'::jsonb)
    FROM investigation_run_revisions r JOIN parents p ON p.id = r.investigation_id
    WHERE r.tenant_id = $1 AND r.cluster_id = $2
), latest AS (
    SELECT * FROM revisions ORDER BY created_at DESC, id DESC LIMIT 1
)
SELECT kind, id, investigation_id, run_id, created_at,
       ARRAY(SELECT e.id FROM jsonb_array_elements_text(ids) WITH ORDINALITY ref(id, n)
             JOIN evidence_snapshots e ON e.id = ref.id::uuid
             WHERE e.tenant_id = $1 AND e.cluster_id = $2 AND (e.expires_at IS NULL OR e.expires_at > now())
             ORDER BY n LIMIT 32) AS evidence_ids,
       jsonb_array_length(ids) AS original_count
FROM latest
