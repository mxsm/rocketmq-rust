-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE INDEX evidence_route_history_resource
    ON evidence_snapshots (tenant_id, cluster_id, resource, observed_at DESC, id DESC)
    WHERE source = 'admin-query' AND resource LIKE 'namesrv-route/%';
