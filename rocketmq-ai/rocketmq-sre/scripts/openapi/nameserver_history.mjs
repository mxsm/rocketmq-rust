// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

export function extendNameserverHistory(document) {
  const schemas = document.components.schemas;
  const text = { type: "string" };
  const uuid = { type: "string", format: "uuid" };
  const time = { type: "string", format: "date-time" };
  const reference = (name) => ({ $ref: "#/components/schemas/" + name });
  const nullable = (item) => ({ anyOf: [item, { type: "null" }] });
  const object = (properties) => ({
    type: "object",
    additionalProperties: false,
    required: Object.keys(properties),
    properties,
  });

  schemas.NameserverRouteHistoryPeer = object({
    peer_id: text,
    state: { type: "string", enum: ["observed", "changed", "unknown"] },
    generation: nullable({ type: "string", pattern: "^[0-9]{1,20}$" }),
    published_at: nullable(time),
    sampled_at: nullable(time),
    oldest_broker_refresh_at: nullable(time),
    newest_broker_refresh_at: nullable(time),
    broker_endpoints: nullable({ type: "integer", minimum: 1, maximum: 256 }),
  });
  schemas.NameserverRouteHistoryPoint = object({
    evidence_id: uuid,
    observed_at: time,
    comparison: {
      type: "string",
      enum: ["compared_equal", "stable_observed_difference", "transient_change_observed", "incomparable"],
    },
    peers: { type: "array", items: reference("NameserverRouteHistoryPeer") },
  });
  schemas.NameserverRouteHistory = object({
    tenant_id: uuid,
    cluster_id: uuid,
    incident_id: uuid,
    topic: text,
    window: object({ start: time, end: time }),
    retained_from: time,
    retained_until: time,
    retention_days: { type: "integer", enum: [30] },
    state: {
      type: "string",
      enum: [
        "equal", "stable_difference", "transient_change", "incomplete",
        "current_only", "history_expired", "no_observations",
      ],
    },
    truncated: { type: "boolean" },
    points: { type: "array", maxItems: 16, items: reference("NameserverRouteHistoryPoint") },
    current: nullable(reference("NameserverRouteHistoryPoint")),
  });

  const parameter = (name, location, schema) => ({ name, in: location, required: true, schema });
  document.paths["/v1/incidents/{id}/nameserver-route-history"] = {
    get: {
      operationId: "getNameserverRouteHistory",
      summary: "Replay retained NameServer observations for one authorized incident, cluster, topic and time window",
      parameters: [
        parameter("id", "path", uuid),
        parameter("cluster_id", "query", uuid),
        parameter("topic", "query", { type: "string", minLength: 1, maxLength: 255 }),
        parameter("start", "query", time),
        parameter("end", "query", time),
      ],
      responses: {
        "200": {
          description: "Discrete observations and separately labeled current context",
          content: { "application/json": { schema: reference("NameserverRouteHistory") } },
        },
        "400": { description: "Invalid or unbounded interval" },
        "403": { description: "Cluster outside scope" },
        "404": { description: "Incident or topic outside scope" },
      },
    },
  };
}
