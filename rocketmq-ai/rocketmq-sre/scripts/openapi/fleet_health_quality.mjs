// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

/** Project capacity evidence separately from the legacy fleet health score. */
export function extendFleetHealthQuality(document) {
  const legacy = document.paths["/v1/fleet/health"].get;
  const schemas = document.components.schemas;
  const ref = (name) => ({ $ref: `#/components/schemas/${name}` });
  const object = (properties) => ({
    type: "object", additionalProperties: false, required: Object.keys(properties), properties,
  });
  const timestamp = { type: "string", format: "date-time" };
  const nullableTime = (description) => ({ anyOf: [timestamp, { type: "null" }], description });
  const response = (name, description) => ({
    description, content: { "application/json": { schema: ref(name) } },
  });
  const error = response("ErrorEnvelope", "Sanitized request refusal");

  schemas.CapacityQualityState = {
    type: "string",
    enum: ["risk", "clear", "unknown"],
    description: "A valid trigger establishes risk even with other evidence missing. Clear requires every configured capacity window pair to be valid and negative. Otherwise the result is unknown.",
  };
  schemas.CapacityQualityReason = {
    type: "string",
    enum: [
      "report_missing", "report_invalid", "policy_mismatch", "capacity_missing",
      "window_missing", "window_invalid", "window_partial", "window_stale",
    ],
  };
  schemas.ClusterHealthQuality = object({
    cluster_id: { type: "string", format: "uuid" },
    external_cluster_key: { type: "string" },
    region: { type: "string" },
    report_present: { type: "boolean", description: "Whether a stored report exists, independently of its validity." },
    report_observed_at: nullableTime("Observation time of the stored report when available."),
    source_observed_at: nullableTime("Oldest known observation of an identified capacity sample. Null when no such observation is available."),
    capacity_state: ref("CapacityQualityState"),
    partial: { type: "boolean" },
    missing_reasons: { type: "array", uniqueItems: true, items: ref("CapacityQualityReason") },
  });
  schemas.FleetHealthQuality = object({
    schema_version: { const: "rocketmq-sre.fleet-health-quality.v1" },
    evaluated_at: { ...timestamp, description: "Server evaluation time in UTC." },
    policy_version: { type: "string", description: "Algorithm version of the effective SLO policy." },
    partial: { type: "boolean" },
    clusters: { type: "array", items: ref("ClusterHealthQuality") },
  });
  document.paths["/v1/fleet/health/quality"] = {
    get: {
      operationId: "getFleetHealthQuality",
      tags: ["Fleet"],
      summary: "Read capacity risk and evidence gaps for authorized clusters",
      description: "Version 1 evaluates only the Store disk_capacity signal across the fast, medium and slow window pairs.",
      security: structuredClone(legacy.security ?? document.security),
      parameters: structuredClone(legacy.parameters),
      responses: {
        200: {
          ...response("FleetHealthQuality", "Capacity quality for the selected fleet region"),
          headers: { "Cache-Control": { schema: { const: "private, no-store" } } },
        },
        400: error, 401: error, 403: error, 503: error,
      },
    },
  };
}
