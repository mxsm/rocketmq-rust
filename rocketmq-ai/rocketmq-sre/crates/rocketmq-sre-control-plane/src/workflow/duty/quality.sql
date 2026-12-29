-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Both first-page queries bind the same tenant and cluster and supply a
-- bounded authorized(id) CTE. Aggregate only revisions of these incidents.
latest AS MATERIALIZED (
    SELECT DISTINCT ON (r.incident_id) r.incident_id, r.id, r.evidence_ids,
           r.rule_result->>'pack_id' AS pack_id, r.rule_result->>'pack_version' AS pack_version,
           r.partial, count(*) OVER (PARTITION BY r.incident_id) AS revisions
    FROM authorized a JOIN diagnosis_revisions r ON r.incident_id = a.id
    ORDER BY r.incident_id, r.revision DESC
), quality AS (
    SELECT d.incident_id, count(e.id) AS visible, min(e.observed_at) AS oldest,
           max(e.observed_at) AS newest, min(e.expires_at) AS retained_until,
           bool_or(e.partial OR e.coverage <> 'available') AS incomplete
    FROM latest d CROSS JOIN LATERAL unnest(d.evidence_ids[1:256]) AS ref(evidence_id)
    JOIN evidence_snapshots e ON e.id = ref.evidence_id AND e.tenant_id = $1 AND e.cluster_id = $2
      AND (e.expires_at IS NULL OR e.expires_at > statement_timestamp())
    WHERE EXISTS (SELECT 1 FROM evidence_links l WHERE l.incident_id = d.incident_id AND l.evidence_id = e.id)
    GROUP BY d.incident_id
), diagnosis AS (
    SELECT a.id AS incident_id,
       coalesce(d.revisions, 0) AS revisions, d.id AS revision_id, d.partial AS diagnosis_partial,
       d.pack_id, d.pack_version, cardinality(d.evidence_ids) AS refs,
       q.visible, q.oldest, q.newest, q.retained_until, q.incomplete
    FROM authorized a LEFT JOIN latest d ON d.incident_id = a.id
    LEFT JOIN quality q ON q.incident_id = a.id
)
