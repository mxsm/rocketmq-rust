-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Each section reads the same statement snapshot and has its own sentinel row.
WITH scoped AS NOT MATERIALIZED (
    SELECT i.*, CASE severity WHEN 'critical' THEN 0 WHEN 'error' THEN 1
                    WHEN 'warning' THEN 2 ELSE 3 END AS priority
    FROM sre_incidents i
    WHERE tenant_id = $1 AND cluster_id = ANY($2) AND created_at <= $4
), active AS NOT MATERIALIZED (
    SELECT * FROM scoped
    WHERE status NOT IN ('resolved', 'escalated')
      AND merged_into_incident_id IS NULL
      AND (suppressed_until IS NULL OR suppressed_until <= $4)
), groups AS (
    (SELECT id, 'new' AS section, created_at AS observed_at
     FROM scoped WHERE created_at >= $3
     ORDER BY created_at DESC, id DESC LIMIT $5)
    UNION ALL
    (SELECT i.id, 'ended', MAX(e.occurred_at) AS ended_at
     FROM incident_timeline e JOIN scoped i ON i.id = e.incident_id AND i.cluster_id = e.cluster_id
     WHERE e.tenant_id = $1 AND e.cluster_id = ANY($2) AND e.occurred_at BETWEEN $3 AND $4
       AND e.event_type = 'incident_status_changed' AND e.details->>'to' IN ('resolved', 'escalated')
       AND e.details->>'to' = i.status
     GROUP BY i.id
     ORDER BY ended_at DESC, i.id DESC LIMIT $5)
    UNION ALL
    (SELECT id, 'unresolved', created_at FROM active
     ORDER BY priority, created_at DESC, id DESC LIMIT $5)
    UNION ALL
    (SELECT id, 'awaiting_acknowledgement', created_at FROM active WHERE acknowledged_at IS NULL
     ORDER BY priority, created_at DESC, id DESC LIMIT $5)
)
SELECT g.section, g.observed_at, i.id, i.cluster_id, i.title, i.resource, i.severity,
       i.owner_name, i.status, i.sla_ack_due_at, i.sla_resolve_due_at
FROM groups g JOIN scoped i ON i.id = g.id
ORDER BY g.section, CASE WHEN g.section IN ('unresolved', 'awaiting_acknowledgement') THEN i.priority END,
         g.observed_at DESC, i.id DESC
