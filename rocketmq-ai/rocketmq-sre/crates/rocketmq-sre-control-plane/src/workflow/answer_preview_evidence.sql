-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Preserve missing references as gaps without returning identifiers outside current scope.
SELECT e.id, e.resource, e.time_range_start, e.time_range_end,
       COALESCE(e.expires_at <= $4, false) AS expired,
       EXISTS (SELECT 1 FROM jsonb_array_elements(a.citations) citation
               WHERE citation->>'evidence_id' = e.id::text
                 AND citation->>'content_hash' = e.content_hash
                 AND citation->>'resource' = e.resource) AS verified
FROM conversation_answer_revisions a
CROSS JOIN LATERAL unnest(a.evidence_ids) WITH ORDINALITY ref(id, position)
LEFT JOIN conversation_evidence_links l ON l.turn_id=a.turn_id AND l.evidence_id=ref.id
LEFT JOIN evidence_snapshots e ON e.id=l.evidence_id AND e.tenant_id=$2 AND e.cluster_id=$3
    AND l.linked_at <= a.created_at AND e.collected_at <= a.created_at
    AND e.time_range_start <= e.time_range_end AND e.observed_at <= $4
WHERE a.id=$1
ORDER BY ref.position
LIMIT 32
