-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE TABLE logger_target_qualifications (
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    report_id UUID NOT NULL,
    target_scope_digest TEXT NOT NULL,
    target_identity_digest TEXT NOT NULL,
    descriptor_version TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    valid_until TIMESTAMPTZ,
    revoked BOOLEAN NOT NULL,
    verified_by TEXT NOT NULL,
    assessment JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, cluster_id, report_id),
    CHECK ((revoked AND valid_until IS NULL) OR
           (NOT revoked AND valid_until IS NOT NULL AND valid_until > observed_at))
);

CREATE INDEX logger_target_qualifications_latest ON logger_target_qualifications (
    tenant_id, cluster_id, target_scope_digest, descriptor_version, target_identity_digest,
    observed_at DESC, revoked DESC, recorded_at DESC, report_id DESC
);

CREATE TRIGGER logger_target_qualifications_append_only
    BEFORE UPDATE OR DELETE ON logger_target_qualifications
    FOR EACH ROW EXECUTE FUNCTION rocketmq_sre_reject_append_only_change();
