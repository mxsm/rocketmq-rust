-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE INDEX notification_timeline_delivery
    ON incident_timeline (tenant_id, cluster_id, incident_id, (details->>'delivery_id'), sequence_id DESC)
    WHERE event_type = 'notification_delivery' AND actor_subject = 'system:notification-outbox';

CREATE INDEX notifications_by_scoped_target ON notification_outbox (tenant_id, cluster_id, target_id, created_at DESC);

-- Timeline entries preserve past attempts. Include the current outbox state when it has
-- no corresponding observation (an unclaimed row, an active claim, or legacy data).
CREATE VIEW notification_attempt_observations AS
SELECT o.tenant_id, o.cluster_id, o.incident_id, o.target_id, o.id AS delivery_id,
       a.event_id, a.observed_at, a.attempt_count, a.channel, a.http_status,
       CASE a.state
           WHEN 'delivered' THEN CASE WHEN a.channel = 'signed_webhook' AND a.http_status BETWEEN 200 AND 299
                                      THEN 'receiver_accepted' ELSE 'unverified' END
           WHEN 'pending' THEN 'queued'
           WHEN 'delivering' THEN 'delivering'
           WHEN 'retry_scheduled' THEN 'retry_scheduled'
           WHEN 'failed' THEN 'failed'
           ELSE 'unverified'
       END AS transport_status
FROM notification_outbox o
CROSS JOIN LATERAL (
    WITH events AS (
        SELECT e.event_id, e.occurred_at AS observed_at, e.details->>'status' AS state,
               CASE WHEN e.details->>'attempt_count' ~ '^[0-9]{1,5}$'
                    THEN (e.details->>'attempt_count')::integer END AS attempt_count,
               CASE WHEN e.details->>'channel' IN ('email', 'pager', 'signed_webhook')
                    THEN e.details->>'channel' END AS channel,
               CASE WHEN jsonb_typeof(e.details->'http_status') = 'number' AND e.details->>'http_status' ~ '^2[0-9]{2}$'
                    THEN (e.details->>'http_status')::integer END AS http_status
        FROM incident_timeline e
        WHERE e.tenant_id = o.tenant_id AND e.cluster_id = o.cluster_id AND e.incident_id = o.incident_id
          AND e.event_type = 'notification_delivery' AND e.actor_subject = 'system:notification-outbox'
          AND e.details->>'delivery_id' = o.id::text
    )
    SELECT event_id, observed_at, state, attempt_count, channel, http_status FROM events
    UNION ALL
    SELECT NULL, COALESCE(o.claimed_at, o.delivered_at, o.created_at), o.status, o.attempt_count, NULL, NULL
    WHERE NOT EXISTS (SELECT 1 FROM events WHERE events.attempt_count = o.attempt_count AND events.state = o.status)
) a;
