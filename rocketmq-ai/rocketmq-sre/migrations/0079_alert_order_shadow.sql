-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Operators opt in one authenticated scope at a time. A comparator belongs
-- to a generation and cannot change beneath an existing stream.
CREATE TABLE alert_shadow_generations (
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    source TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation > 0),
    ordering_mode TEXT NOT NULL CHECK (ordering_mode IN ('event_time', 'strict_sequence')),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tenant_id, cluster_id, source, generation),
    UNIQUE (tenant_id, cluster_id, source, generation, ordering_mode)
);
CREATE UNIQUE INDEX alert_shadow_active ON alert_shadow_generations (tenant_id, cluster_id, source) WHERE enabled;

CREATE TABLE alert_shadow_streams (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    source TEXT NOT NULL,
    generation BIGINT NOT NULL,
    ordering_mode TEXT NOT NULL,
    source_key BYTEA NOT NULL CHECK (octet_length(source_key) = 32),
    target_key BYTEA NOT NULL CHECK (octet_length(target_key) = 32),
    head_id UUID,
    occurrence_count BIGINT NOT NULL DEFAULT 0 CHECK (occurrence_count >= 0),
    FOREIGN KEY (tenant_id, cluster_id, source, generation, ordering_mode)
        REFERENCES alert_shadow_generations (tenant_id, cluster_id, source, generation, ordering_mode),
    UNIQUE (tenant_id, cluster_id, source, generation, source_key, target_key)
);

-- Keep old IDs as evidence, without imposing any new retention constraint on
-- the legacy writer. Exact instants are also stored as canonical UTC strings
-- because PostgreSQL timestamps round source nanoseconds to microseconds.
CREATE TABLE alert_shadow_details (
    id UUID PRIMARY KEY,
    stream_id UUID NOT NULL REFERENCES alert_shadow_streams(id),
    legacy_alert_id UUID NOT NULL,
    legacy_sequence_id BIGINT NOT NULL,
    cycle_start TIMESTAMPTZ NOT NULL,
    cycle_key TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    occurred_key TEXT NOT NULL,
    ordering_id BIGINT NOT NULL CHECK (ordering_id >= 0),
    content_digest BYTEA NOT NULL CHECK (octet_length(content_digest) = 32),
    status TEXT NOT NULL CHECK (status IN ('firing', 'resolved')),
    processing_state TEXT NOT NULL CHECK (processing_state IN ('advanced', 'historical')),
    correlation_result TEXT NOT NULL CHECK (correlation_result IN ('linked', 'unmatched', 'historical', 'unverified')),
    incident_id UUID,
    legacy_status TEXT NOT NULL,
    legacy_last_sequence BIGINT NOT NULL,
    difference_reason TEXT,
    CHECK ((correlation_result = 'linked') = (incident_id IS NOT NULL)),
    UNIQUE (stream_id, cycle_key, ordering_id),
    UNIQUE (stream_id, id)
);
ALTER TABLE alert_shadow_streams ADD FOREIGN KEY (id, head_id) REFERENCES alert_shadow_details(stream_id, id);
CREATE INDEX alert_shadow_legacy_detail ON alert_shadow_details(legacy_sequence_id);

-- Each verified stream contributes at most one candidate. A second candidate
-- revokes a previously unique resolution, even under concurrent insertion.
CREATE TABLE alert_shadow_aliases (
    stream_id UUID NOT NULL REFERENCES alert_shadow_streams(id),
    legacy_source_event_id TEXT NOT NULL,
    PRIMARY KEY (stream_id, legacy_source_event_id)
);
CREATE VIEW alert_shadow_alias_resolution AS
    SELECT s.tenant_id, s.cluster_id, s.source, s.generation, a.legacy_source_event_id,
           CASE WHEN count(*) = 1 THEN (array_agg(s.id))[1] END AS stream_id,
           CASE WHEN count(*) > 1 THEN 'ambiguous_alias' END AS reason
    FROM alert_shadow_aliases a JOIN alert_shadow_streams s ON s.id = a.stream_id
    GROUP BY s.tenant_id, s.cluster_id, s.source, s.generation, a.legacy_source_event_id;

CREATE TABLE alert_shadow_reviews (
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    source TEXT NOT NULL,
    generation BIGINT NOT NULL,
    legacy_alert_id UUID NOT NULL,
    legacy_sequence_id BIGINT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (tenant_id, cluster_id, source, generation, legacy_sequence_id, reason)
);

-- Only copy identity and provenance that are actually known. No migration
-- creates stream heads, links, timeline events, notification intents or SSE.
CREATE TABLE alert_shadow_legacy (
    legacy_sequence_id BIGINT PRIMARY KEY,
    legacy_alert_id UUID NOT NULL,
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    status TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    cycle_start TIMESTAMPTZ,
    ordering_mode TEXT NOT NULL DEFAULT 'unknown',
    processing_state TEXT NOT NULL DEFAULT 'unverified'
);
CREATE FUNCTION backfill_alert_shadow_legacy() RETURNS BIGINT LANGUAGE sql AS $$
    WITH inserted AS (
        INSERT INTO alert_shadow_legacy (legacy_sequence_id, legacy_alert_id, tenant_id, cluster_id,
                                         source, source_event_id, status, occurred_at)
        SELECT o.sequence_id, a.id, a.tenant_id, a.cluster_id, a.source, a.source_event_id, o.status, o.occurred_at
        FROM alert_occurrences o JOIN alert_events a ON a.id = o.alert_id
        WHERE NOT EXISTS (
            SELECT FROM alert_shadow_details d
            WHERE d.legacy_sequence_id = o.sequence_id AND d.legacy_alert_id = a.id
              AND d.occurred_at = o.occurred_at AND d.status = o.status
        )
        ON CONFLICT (legacy_sequence_id) DO NOTHING
        RETURNING 1
    )
    SELECT count(*) FROM inserted
$$;
SELECT backfill_alert_shadow_legacy();

CREATE VIEW alert_shadow_differences AS
    SELECT tenant_id, cluster_id, source, generation, reason, count(*) AS total
    FROM (
        SELECT s.tenant_id, s.cluster_id, s.source, s.generation, d.difference_reason AS reason
        FROM alert_shadow_details d JOIN alert_shadow_streams s ON s.id = d.stream_id
        WHERE d.difference_reason IS NOT NULL
        UNION ALL
        SELECT tenant_id, cluster_id, source, generation, reason FROM alert_shadow_reviews
        UNION ALL
        SELECT tenant_id, cluster_id, source, generation, reason FROM alert_shadow_alias_resolution
        WHERE reason IS NOT NULL
        UNION ALL
        SELECT h.tenant_id, h.cluster_id, h.source, NULL::bigint, 'unknown_history'
        FROM alert_shadow_legacy h
        WHERE NOT EXISTS (
            SELECT FROM alert_shadow_details d
            WHERE d.legacy_sequence_id = h.legacy_sequence_id AND d.legacy_alert_id = h.legacy_alert_id
              AND d.occurred_at = h.occurred_at AND d.status = h.status
        )
    ) AS differences
    GROUP BY tenant_id, cluster_id, source, generation, reason;
