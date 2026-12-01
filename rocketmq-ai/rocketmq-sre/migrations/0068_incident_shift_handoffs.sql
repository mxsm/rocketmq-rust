-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE TABLE incident_shift_handoff_versions (
    sequence_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    incident_id UUID NOT NULL REFERENCES sre_incidents(id),
    handoff_id UUID NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    kind TEXT NOT NULL CHECK (kind IN ('created', 'accepted', 'corrected')),
    command_hash BYTEA NOT NULL CHECK (octet_length(command_hash) = 32),
    snapshot JSONB NOT NULL CHECK (jsonb_typeof(snapshot) = 'object'),
    occurred_at TIMESTAMPTZ NOT NULL,
    UNIQUE (tenant_id, cluster_id, incident_id, handoff_id, version),
    CHECK (snapshot->>'event_id' = event_id::text AND snapshot->>'handoff_id' = handoff_id::text),
    CHECK ((snapshot->>'version')::integer = version AND snapshot->>'kind' = kind),
    CHECK ((kind = 'created') = (version = 1))
);
CREATE INDEX incident_shift_handoff_history
    ON incident_shift_handoff_versions (tenant_id, cluster_id, incident_id, sequence_id DESC);
CREATE INDEX incident_shift_handoff_recipient
    ON incident_shift_handoff_versions (tenant_id, (snapshot #>> '{notes,owner}'), cluster_id)
    WHERE snapshot->>'accepted_at' IS NULL;
CREATE UNIQUE INDEX incident_shift_handoff_first_acceptance
    ON incident_shift_handoff_versions (tenant_id, cluster_id, incident_id, handoff_id)
    WHERE kind = 'accepted';
CREATE TRIGGER incident_shift_handoff_append_only
    BEFORE UPDATE OR DELETE ON incident_shift_handoff_versions
    FOR EACH ROW EXECUTE FUNCTION rocketmq_sre_reject_append_only_change();
