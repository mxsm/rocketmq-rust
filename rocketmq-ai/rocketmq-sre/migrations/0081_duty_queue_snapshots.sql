-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- One immutable projection per refresh. Tokens are random page handles, never
-- offsets supplied by the caller. Scope lookups inspect at most three rows.
CREATE TABLE duty_queue_snapshots (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    subject_hash BYTEA NOT NULL CHECK (octet_length(subject_hash) = 32),
    cluster_id UUID NOT NULL,
    grants_hash BYTEA NOT NULL CHECK (octet_length(grants_hash) = 32),
    filters_hash BYTEA NOT NULL CHECK (octet_length(filters_hash) = 32),
    observed_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count BETWEEN 0 AND 2000),
    handles UUID[] NOT NULL CHECK (cardinality(handles) BETWEEN 1 AND 8001),
    projection BYTEA NOT NULL,
    CHECK (expires_at > observed_at AND expires_at <= observed_at + INTERVAL '120 seconds'),
    CHECK (octet_length(projection) + 16 * cardinality(handles) <= 2097152)
);

CREATE INDEX duty_queue_owner ON duty_queue_snapshots (tenant_id, subject_hash, observed_at DESC, id);
CREATE INDEX duty_queue_expiry ON duty_queue_snapshots (expires_at, id);
