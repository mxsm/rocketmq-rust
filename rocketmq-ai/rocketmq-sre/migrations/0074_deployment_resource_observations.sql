-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- The Fleet index holds only the latest value. Preserve the two actual reads
-- that bracket a change before the index is overwritten.
CREATE TABLE deployment_resource_observations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    resource TEXT NOT NULL,
    image_digest TEXT NOT NULL,
    health TEXT NOT NULL,
    rollout_id UUID,
    observed_at TIMESTAMPTZ NOT NULL,
    previous_digest TEXT,
    previous_at TIMESTAMPTZ,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, cluster_id, resource, observed_at, image_digest, health)
);

CREATE INDEX deployment_resource_by_artifact
    ON deployment_resource_observations (tenant_id, cluster_id, lower(image_digest), observed_at DESC);
CREATE INDEX deployment_resource_by_resource
    ON deployment_resource_observations (tenant_id, cluster_id, resource, observed_at DESC);

CREATE FUNCTION record_deployment_resource_observation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    prior_digest TEXT;
    prior_at TIMESTAMPTZ;
    rollout UUID;
BEGIN
    IF NEW.image_digest IS NULL THEN RETURN NEW; END IF;
    IF TG_OP = 'UPDATE' AND OLD.observed_at < NEW.observed_at AND OLD.image_digest IS NOT NULL THEN
        prior_digest := OLD.image_digest;
        prior_at := OLD.observed_at;
    END IF;
    IF NEW.attributes->>'rollout_id' ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
        rollout := (NEW.attributes->>'rollout_id')::uuid;
    END IF;
    INSERT INTO deployment_resource_observations
        (tenant_id, cluster_id, resource, image_digest, health, rollout_id, observed_at, previous_digest, previous_at)
    VALUES (NEW.tenant_id, NEW.cluster_id, NEW.component, NEW.image_digest, NEW.health, rollout, NEW.observed_at,
            prior_digest, prior_at)
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;

CREATE TRIGGER fleet_asset_deployment_readback AFTER INSERT OR UPDATE ON fleet_asset_index
    FOR EACH ROW EXECUTE FUNCTION record_deployment_resource_observation();

-- A pre-upgrade row is a single observation with no known prior image.
INSERT INTO deployment_resource_observations (tenant_id, cluster_id, resource, image_digest, health, observed_at)
SELECT tenant_id, cluster_id, component, image_digest, health, observed_at
FROM fleet_asset_index WHERE image_digest IS NOT NULL;
