-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- The caller appends summary and result CTEs to this statement. Both sources,
-- the full group counts and the bounded projection share one snapshot and one clock.
WITH bounds AS (
    SELECT statement_timestamp() AS observed_at,
           CASE $5::text WHEN 'all' THEN NULL
                         WHEN 'follow' THEN statement_timestamp() - interval '24 hours'
                         ELSE $6::timestamptz END AS window_start,
           CASE $5::text WHEN 'all' THEN NULL
                         WHEN 'follow' THEN statement_timestamp()
                         ELSE $7::timestamptz END AS window_end
), scoped AS (
    SELECT i.id, 'incident'::text AS kind, i.title, i.resource, i.status,
           i.owner_name AS owner, i.severity, i.updated_at,
           i.acknowledged_at IS NULL AS unacked, i.sla_ack_due_at, i.sla_resolve_due_at
    FROM sre_incidents i CROSS JOIN bounds b
    WHERE i.tenant_id = $1::uuid AND i.cluster_id = $2::uuid
      AND i.created_at <= b.observed_at
      AND ($10::text IS NULL OR i.owner_name = $10)
      AND ($11::text IS NULL OR i.severity = $11)
      AND (i.status IN ('resolved', 'escalated')) = $12::boolean
      AND ($12 OR (i.merged_into_incident_id IS NULL
                    AND (i.suppressed_until IS NULL OR i.suppressed_until <= b.observed_at)))
    UNION ALL
    SELECT i.id, 'investigation', i.title, i.resource, i.status,
           NULL, NULL, i.updated_at, false, NULL, NULL
    FROM investigations i CROSS JOIN bounds b
    WHERE i.tenant_id = $1 AND i.cluster_id = $2 AND i.created_at <= b.observed_at
      AND $4::text = 'overview' AND $10 IS NULL AND $11 IS NULL
      AND (i.status IN ('closed', 'promoted')) = $12
), classified AS (
    SELECT s.*,
           -- First match wins, even when both SLA deadlines have passed.
           CASE WHEN $12 THEN 'history'
                WHEN s.unacked AND s.severity = 'critical' THEN 'critical_unacked'
                WHEN s.unacked AND s.sla_ack_due_at <= b.observed_at THEN 'ack_overdue'
                WHEN s.sla_resolve_due_at <= b.observed_at THEN 'resolve_overdue'
                WHEN s.unacked THEN 'unacked'
                WHEN s.kind = 'investigation' AND s.status = 'needs_evidence' THEN 'needs_evidence'
                ELSE 'other' END AS group_name,
           b.window_start IS NOT NULL AND s.updated_at < b.window_start AS carry_over
    FROM scoped s CROSS JOIN bounds b
    WHERE ($8::text IS NULL OR s.resource = $8)
      AND ($9::text IS NULL OR s.status = $9)
      AND s.updated_at <= b.observed_at
      AND (b.window_end IS NULL OR CASE WHEN $5 = 'calendar' THEN s.updated_at < b.window_end
                                        ELSE s.updated_at <= b.window_end END)
), candidates AS MATERIALIZED (
    SELECT id, kind, title, resource, status, owner, severity, updated_at, group_name, carry_over,
           CASE WHEN $12 THEN NULL WHEN unacked THEN sla_ack_due_at
                ELSE sla_resolve_due_at END AS due_at,
           CASE group_name WHEN 'critical_unacked' THEN 0 WHEN 'ack_overdue' THEN 1
                           WHEN 'resolve_overdue' THEN 2 WHEN 'unacked' THEN 3
                           WHEN 'needs_evidence' THEN 4 ELSE 5 END AS priority,
           CASE severity WHEN 'critical' THEN 0 WHEN 'error' THEN 1
                         WHEN 'warning' THEN 2 WHEN 'info' THEN 3 ELSE 4 END AS severity_rank
    FROM classified
    WHERE NOT carry_over OR group_name IN ('critical_unacked', 'ack_overdue', 'resolve_overdue')
), counts AS (
    SELECT group_name, carry_over, count(*) AS total,
           count(*) FILTER (WHERE kind='incident') AS incidents
    FROM candidates GROUP BY group_name, carry_over
), page AS (
    SELECT id, kind, title, resource, status, owner, severity, due_at, updated_at, group_name, carry_over,
           row_number() OVER (ORDER BY priority, severity_rank, due_at NULLS LAST,
                                       updated_at DESC, kind, id) AS ordinal
    FROM (
        SELECT * FROM candidates
        ORDER BY priority, severity_rank, due_at NULLS LAST, updated_at DESC, kind, id
        LIMIT $3::bigint
    ) bounded
)
