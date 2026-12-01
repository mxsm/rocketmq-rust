-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- Existing deliveries have no recorded signing identity. Accept callbacks only
-- after the worker has claimed a SignedWebhook delivery under this contract.
ALTER TABLE notification_outbox ADD COLUMN receipt_secret_reference TEXT;

CREATE TABLE notification_receiver_receipts (
    target_id UUID NOT NULL REFERENCES notification_targets(id),
    receipt_id UUID NOT NULL,
    delivery_id UUID NOT NULL REFERENCES notification_outbox(id),
    received_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (target_id, receipt_id)
);
CREATE INDEX notification_receipts_delivery ON notification_receiver_receipts(delivery_id, received_at);

CREATE TABLE notification_delivery_acknowledgements (
    delivery_id UUID PRIMARY KEY REFERENCES notification_outbox(id),
    incident_id UUID NOT NULL UNIQUE REFERENCES sre_incidents(id),
    acknowledged_by TEXT NOT NULL,
    acknowledged_at TIMESTAMPTZ NOT NULL
);

CREATE VIEW notification_delivery_confirmations AS
SELECT o.id AS delivery_id,
       (SELECT MIN(r.received_at) FROM notification_receiver_receipts r WHERE r.delivery_id=o.id) AS signed_received_at,
       a.acknowledged_at AS human_acknowledged_at,
       (o.receipt_secret_reference IS NOT NULL AND i.acknowledged_at IS NULL AND i.acknowledged_by IS NULL) AS can_acknowledge
FROM notification_outbox o JOIN sre_incidents i ON i.id=o.incident_id AND i.tenant_id=o.tenant_id AND i.cluster_id=o.cluster_id
LEFT JOIN notification_delivery_acknowledgements a ON a.delivery_id=o.id;
