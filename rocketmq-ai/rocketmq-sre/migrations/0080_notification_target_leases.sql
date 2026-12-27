-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

ALTER TABLE notification_targets ADD COLUMN last_served_at TIMESTAMPTZ;

-- Legacy workers could have multiple requests in flight for a target. Keep
-- them visible as blockers until settlement or expiry, without rewriting
-- their tokens or making an upgrade fail on duplicate in-flight deliveries.
ALTER TABLE notification_outbox
    ADD COLUMN target_lease BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT notification_outbox_target_lease_check CHECK (
        NOT target_lease OR (status = 'delivering' AND claim_token IS NOT NULL AND claimed_at IS NOT NULL)
    );

-- Pre-0022 deliveries may have no claim timestamp. Start a full grace
-- period here rather than dispatching immediately or blocking forever.
UPDATE notification_outbox
   SET claimed_at = statement_timestamp()
 WHERE status = 'delivering' AND claimed_at IS NULL;

CREATE UNIQUE INDEX notification_outbox_target_lease_uq
    ON notification_outbox (tenant_id, target_id)
    WHERE status = 'delivering' AND target_lease;

CREATE INDEX notification_outbox_active_target
    ON notification_outbox (tenant_id, target_id)
    WHERE status = 'delivering';

CREATE INDEX notification_outbox_due_head
    ON notification_outbox (tenant_id, target_id, (COALESCE(next_attempt_at, created_at)), created_at, id)
    WHERE status IN ('pending', 'retry_scheduled');
