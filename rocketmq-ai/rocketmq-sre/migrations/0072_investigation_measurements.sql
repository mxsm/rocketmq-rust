-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE TABLE investigation_measurements (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    investigation_id UUID NOT NULL REFERENCES investigations(id),
    kind TEXT NOT NULL CHECK (kind IN ('useful_evidence','workload_sli','operator_time','provider_invoice','actionability')),
    source_ref TEXT NOT NULL CHECK (char_length(source_ref) BETWEEN 1 AND 160),
    fact JSONB NOT NULL CHECK (jsonb_typeof(fact) = 'object' AND fact->>'kind' = kind),
    window_start TIMESTAMPTZ,
    effective_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    recorded_by TEXT NOT NULL,
    CHECK (window_start IS NULL OR window_start < effective_at),
    UNIQUE (tenant_id, cluster_id, kind, source_ref)
);

CREATE INDEX investigation_measurements_case
    ON investigation_measurements (tenant_id, cluster_id, investigation_id, kind, effective_at, id);
CREATE INDEX investigation_measurements_operator
    ON investigation_measurements (tenant_id, recorded_by, effective_at)
    WHERE kind='operator_time';

CREATE TRIGGER investigation_measurements_append_only
    BEFORE UPDATE OR DELETE ON investigation_measurements
    FOR EACH ROW EXECUTE FUNCTION reject_finops_append_only_mutation();
