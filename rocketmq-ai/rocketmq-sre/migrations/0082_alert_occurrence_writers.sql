-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Absence selects the legacy contract. To promote an audited generation,
-- disable comparison first, then insert its writer in the same transaction.
-- A paused writer can still serve receipts. Never route it back through v1.
CREATE TABLE alert_occurrence_writers (
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    source TEXT NOT NULL,
    generation BIGINT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('active', 'replay_only')),
    comparison_enabled BOOLEAN NOT NULL DEFAULT FALSE CHECK (NOT comparison_enabled),
    PRIMARY KEY (tenant_id, cluster_id, source)
);
ALTER TABLE alert_shadow_generations
    ADD UNIQUE (tenant_id, cluster_id, source, generation, enabled);
ALTER TABLE alert_occurrence_writers
    ADD FOREIGN KEY (tenant_id, cluster_id, source, generation, comparison_enabled)
    REFERENCES alert_shadow_generations (tenant_id, cluster_id, source, generation, enabled);

-- A shared transaction lock in each ingest protects even an absent routing
-- row. Promotion waits for every admitted v1 business transaction to finish.
CREATE FUNCTION guard_alert_occurrence_writer() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND
        (NEW.tenant_id, NEW.cluster_id, NEW.source, NEW.generation)
        IS DISTINCT FROM (OLD.tenant_id, OLD.cluster_id, OLD.source, OLD.generation)) THEN
        RAISE EXCEPTION 'pause the alert writer with replay_only instead';
    END IF;
    IF TG_OP = 'INSERT' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(
            'alert-writer:' || NEW.tenant_id || ':' || NEW.cluster_id || ':' || NEW.source, 0));
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER alert_writer_guard BEFORE INSERT OR UPDATE OR DELETE ON alert_occurrence_writers
    FOR EACH ROW EXECUTE FUNCTION guard_alert_occurrence_writer();

-- A verified shadow detail is already a durable observation identity. Reuse
-- it at cutover, retaining the old alert and occurrence IDs for old readers.
ALTER TABLE alert_shadow_details
    ADD COLUMN atomic_writer BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN recurrence BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX alert_stream_linked_cycles ON alert_shadow_details (stream_id, cycle_start DESC)
    WHERE incident_id IS NOT NULL;
CREATE INDEX alert_scoped_alias ON alert_shadow_aliases (legacy_source_event_id, stream_id);

-- The v1 workflow table requires a real target. Linked alert entries share
-- its entry ID. Orphan and historical entries only have an occurrence.
CREATE TABLE alert_entry_receipts (
    entry_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 256),
    request_hash TEXT NOT NULL CHECK (request_hash ~ '^sha256:[0-9a-f]{64}$'),
    occurrence_id UUID NOT NULL REFERENCES alert_shadow_details(id),
    correlation_id UUID NOT NULL,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, cluster_id, idempotency_key)
);
