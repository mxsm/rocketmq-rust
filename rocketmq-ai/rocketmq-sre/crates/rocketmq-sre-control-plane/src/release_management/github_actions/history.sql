-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

WITH candidates AS (
    SELECT *, CASE lifecycle WHEN 'completed' THEN 3 WHEN 'in_progress' THEN 2 ELSE 1 END AS lifecycle_rank
    FROM github_workflow_observations
    WHERE tenant_id=$1 AND cluster_id=$2 AND resource=$3 AND source_at BETWEEN $4 AND $5
), latest AS (
    SELECT DISTINCT ON (source_id, repository_id, run_id) *
    FROM candidates
    ORDER BY source_id, repository_id, run_id, run_attempt DESC, lifecycle_rank DESC, source_at DESC, id DESC
), conflicts AS (
    SELECT source_id, repository_id, run_id, run_attempt
    FROM candidates WHERE lifecycle='completed'
    GROUP BY source_id, repository_id, run_id, run_attempt
    HAVING COUNT(DISTINCT (COALESCE(conclusion,'unknown'),head_sha))>1
)
SELECT l.id, l.source_id, l.mapping_revision, l.repository, l.workflow_path, l.environment, l.run_id::text AS run_id,
       l.run_attempt, l.head_sha, l.head_branch, l.trigger_kind, l.source_at, l.received_at,
       CASE WHEN c.run_id IS NOT NULL THEN 'conflict' ELSE l.lifecycle END AS lifecycle,
       CASE WHEN c.run_id IS NULL THEN l.conclusion END AS conclusion,
       'https://github.com/'||l.repository||'/actions/runs/'||l.run_id::text||'/attempts/'||l.run_attempt::text AS source_url
FROM latest l LEFT JOIN conflicts c USING(source_id, repository_id, run_id, run_attempt)
ORDER BY l.source_at DESC,l.id DESC LIMIT $6;
