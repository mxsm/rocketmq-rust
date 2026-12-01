-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE INDEX sre_incidents_scope_created
    ON sre_incidents (tenant_id, cluster_id, created_at DESC, id DESC);

CREATE INDEX incident_timeline_terminal_window
    ON incident_timeline (tenant_id, cluster_id, occurred_at DESC, incident_id)
    WHERE event_type = 'incident_status_changed' AND details->>'to' IN ('resolved', 'escalated');
