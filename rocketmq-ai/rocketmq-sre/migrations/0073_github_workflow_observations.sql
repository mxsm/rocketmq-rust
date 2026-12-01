-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE TABLE github_workflow_observations (
    id UUID PRIMARY KEY, source_id UUID NOT NULL, mapping_revision INTEGER NOT NULL CHECK (mapping_revision > 0),
    tenant_id UUID NOT NULL, cluster_id UUID NOT NULL REFERENCES clusters(id), resource TEXT NOT NULL,
    environment TEXT NOT NULL, repository_id BIGINT NOT NULL, repository TEXT NOT NULL, workflow_id BIGINT NOT NULL,
    workflow_path TEXT NOT NULL, head_branch TEXT NOT NULL, trigger_kind TEXT NOT NULL,
    delivery_id UUID NOT NULL, raw_digest TEXT NOT NULL, semantic_digest TEXT NOT NULL,
    run_id BIGINT NOT NULL, run_attempt INTEGER NOT NULL, head_sha TEXT NOT NULL,
    lifecycle TEXT NOT NULL CHECK (lifecycle IN ('requested','in_progress','completed')),
    conclusion TEXT, source_at TIMESTAMPTZ NOT NULL, received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(source_id,delivery_id), UNIQUE(source_id,raw_digest), UNIQUE(source_id,semantic_digest)
);
CREATE INDEX github_workflow_scope_time ON github_workflow_observations(tenant_id,cluster_id,resource,source_at DESC);
