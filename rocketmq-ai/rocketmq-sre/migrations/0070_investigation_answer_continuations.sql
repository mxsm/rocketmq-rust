-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- A saved answer can start one run per chosen parent, including across operators and browser sessions.
CREATE UNIQUE INDEX investigation_runs_answer_parent
    ON investigation_runs (tenant_id, cluster_id, investigation_id, (run_snapshot #>> '{answer_source,answer_revision_id}'))
    WHERE run_snapshot ? 'answer_source';
