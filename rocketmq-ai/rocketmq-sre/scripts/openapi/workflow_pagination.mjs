// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

import { importWorkflowSchema } from "./investigation_run.mjs";

// Both legacy lists already accept WorkflowListQuery. Keep the original
// cluster parameter and replace only the two optional paging parameters.
export function extendWorkflowPagination(document) {
  for (const path of ["/v1/incidents", "/v1/investigations"]) {
    const operation = document.paths[path].get;
    operation.parameters = [
      ...operation.parameters.filter(({ name }) => name !== "cursor" && name !== "limit"),
      { name: "cursor", in: "query", required: false, schema: { type: "string", format: "uuid" } },
      { name: "limit", in: "query", required: false, schema: { type: "integer", minimum: 1, maximum: 200, default: 50 } },
    ];
  }
}

// The duty page has a snapshot cursor and an explicit nullable summary.
// Neither belongs to the legacy WorkflowPage contract.
export function extendDutyIncidents(document, incidentSchema) {
  const schemas = document.components.schemas;
  importWorkflowSchema(schemas, "Incident", incidentSchema);
  const ref = (name) => ({ $ref: `#/components/schemas/${name}` });
  const object = (required, optional = {}) => ({
    type: "object", additionalProperties: false, required: Object.keys(required),
    properties: { ...required, ...optional },
  });
  const nullable = (schema) => ({ anyOf: [schema, { type: "null" }] });
  const timestamp = { type: "string", format: "date-time" };
  const strings = { type: "array", items: { type: "string" } };
  schemas.DutyDiagnosisSummary = object({
    revision_count: {
      ...nullable({ type: "integer", minimum: 0 }),
      description: "Zero confirms no revisions. Null means the count could not be verified.",
    },
    latest_diagnosis_partial: {
      ...nullable({ type: "boolean" }),
      description: "Quality of the highest revision. Null means unknown or expired.",
    },
    observed_at: {
      ...nullable(timestamp),
      description: "Oldest verified observation cited by the latest diagnosis.",
    },
    valid_until: {
      ...nullable(timestamp),
      description: "Inclusive freshness deadline for the evidence, independent of snapshot expiry.",
    },
    source_gaps: strings,
  });
  schemas.DutyIncidentRow = object({
    incident: ref("Incident"),
    diagnosis_summary: nullable(ref("DutyDiagnosisSummary")),
  });
  schemas.DutyIncidentPage = object({
    schema_version: { const: "rocketmq-sre.duty-incidents.v1" },
    observed_at: timestamp,
    expires_at: timestamp,
    next_cursor: nullable({ type: "string" }),
    partial: { type: "boolean", description: "Snapshot truncation, independent of diagnosis quality." },
    warnings: strings,
    items: { type: "array", maxItems: 200, items: ref("DutyIncidentRow") },
  }, {
    first_cursor: {
      ...nullable({ type: "string" }),
      description: "Opaque cursor to replay the first page of this frozen snapshot. Omitting the request cursor starts a new snapshot.",
    },
  });
  const response = (name, description) => ({
    description, content: { "application/json": { schema: ref(name) } },
  });
  const error = response("ErrorEnvelope", "Sanitized request refusal");
  document.paths["/v1/operations/duty-queue/incidents"] = {
    get: {
      operationId: "listDutyIncidents",
      summary: "Read authorized incidents and their diagnosis summaries in one snapshot",
      description: "Reuse the opaque cursor within the same authorized scope and page size. Discard expired or revoked snapshots. A null summary leaves revision count and evidence quality unknown.",
      security: [{ oidc: ["rocketmq:read"] }],
      parameters: [
        { $ref: "#/components/parameters/ClusterId" },
        { name: "limit", in: "query", required: false, schema: { type: "integer", minimum: 1, maximum: 200, default: 50 } },
        { name: "cursor", in: "query", required: false, schema: { type: "string" } },
      ],
      responses: {
        200: {
          ...response("DutyIncidentPage", "Bounded incident snapshot with nullable diagnosis summaries"),
          headers: { "Cache-Control": { schema: { const: "private, no-store" } } },
        },
        400: error, 401: error, 403: error, 404: error,
        409: response("ErrorEnvelope", "Snapshot unavailable. Start a new read without a cursor."),
        503: error,
      },
    },
  };
}
