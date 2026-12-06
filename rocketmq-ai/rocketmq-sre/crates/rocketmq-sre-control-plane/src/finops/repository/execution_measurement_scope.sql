-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

SELECT EXISTS (
    SELECT 1 FROM executions e
    JOIN sre_incidents i ON i.id::text=e.request_snapshot#>>'{plan,incident_id}'
        AND i.tenant_id=e.tenant_id AND i.cluster_id=e.cluster_id
    JOIN investigations v ON (v.id=i.investigation_id OR v.incident_id=i.id)
        AND v.tenant_id=i.tenant_id AND v.cluster_id=i.cluster_id
    JOIN clusters c ON c.id=e.cluster_id
    WHERE e.tenant_id=$1 AND e.cluster_id=$2 AND e.id=$3 AND v.id=$4
        AND e.requested_by<>$5 AND e.request_snapshot#>>'{plan,created_by}'<>$5
        AND EXISTS (SELECT FROM jsonb_array_elements(e.request_snapshot#>'{plan,steps}') s WHERE s->>'id'=$6
            AND (NOT $7 OR s->>'action'='observability.logger_level_ttl.v1'))
        AND NOT EXISTS (SELECT FROM jsonb_array_elements(e.request_snapshot->'approvals') a WHERE a->>'approver_subject'=$5)
        AND (NOT $7 OR c.environment IN ('test','development'))
)
