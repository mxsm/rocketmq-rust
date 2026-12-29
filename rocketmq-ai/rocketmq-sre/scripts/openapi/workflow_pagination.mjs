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

const ref = (name) => ({ $ref: `#/components/schemas/${name}` });
const object = (required, optional = {}) => ({
  type: "object", additionalProperties: false, required: Object.keys(required),
  properties: { ...required, ...optional },
});
const nullable = (schema) => ({ anyOf: [schema, { type: "null" }] });
const timestamp = { type: "string", format: "date-time" };
const strings = { type: "array", items: { type: "string" } };
const response = (name, description) => ({
  description, content: { "application/json": { schema: ref(name) } },
});
const error = response("ErrorEnvelope", "Sanitized request refusal");

// The duty page has a snapshot cursor and an explicit nullable summary.
// Neither belongs to the legacy WorkflowPage contract.
export function extendDutyIncidents(document, incidentSchema) {
  const schemas = document.components.schemas;
  importWorkflowSchema(schemas, "Incident", incidentSchema);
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
  extendDutyQueue(document);
}

function extendDutyQueue(document) {
  const schemas = document.components.schemas;
  const options = (...values) => ({ type: "string", enum: values });
  const query = (name, schema, description) => ({ name, in: "query", required: false, schema, description });
  const id = { type: "string", format: "uuid" };
  const view = options("overview", "incidents");
  const mode = options("all", "follow", "absolute", "calendar");
  const severity = options("critical", "error", "warning", "info");
  const status = options("new", "open", "collecting", "diagnosing", "needs_evidence", "monitoring",
    "resolved", "escalated", "closed", "promoted");
  const filter = { type: "string", minLength: 1, maxLength: 512 };
  const group = options("critical_unacked", "ack_overdue", "resolve_overdue", "unacked", "needs_evidence", "other", "history");
  const cursor = {
    type: "string",
    pattern: "^dq1[.][0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
  };
  const carry_over = {
    type: "boolean",
    description: "An active critical unacknowledged or overdue incident last updated before the window.",
  };
  schemas.DutyQueueCount = object({
    group, carry_over, total: { type: "integer", minimum: 0 },
    first_cursor: {
      ...nullable(cursor),
      description: "First page of this group and carry-over partition in the current view. Null if truncated before this group.",
    },
  });
  schemas.DutyQueueRow = object({
    id, kind: options("incident", "investigation"), group, carry_over,
    title: { type: "string" }, status, owner: nullable({ type: "string" }),
    severity: nullable(severity), resource: nullable({ type: "string" }),
    updated_at: timestamp, due_at: nullable(timestamp), diagnosis_summary: nullable(ref("DutyDiagnosisSummary")),
  });
  schemas.DutyQueuePage = object({
    schema_version: { const: "rocketmq-sre.duty-queue.v1" },
    cluster_id: id, view, mode, history: { type: "boolean" }, observed_at: timestamp,
    window_start: nullable(timestamp), window_end: nullable(timestamp),
    counts: {
      type: "array", items: ref("DutyQueueCount"),
      description: "Disjoint counts across all authorized matches before the page limit, split by carry-over.",
    },
    items: { type: "array", maxItems: 200, items: ref("DutyQueueRow") },
    partial: { type: "boolean", description: "Snapshot truncated at 2,000 rows or 2 MiB. Narrow the filters. Ordinary pagination is complete." },
    expires_at: { ...timestamp, description: "Exclusive snapshot expiry, at most 120 seconds after observed_at." },
    first_cursor: { ...cursor, description: "Replay the first page of this view and partition." },
    incidents_cursor: { ...cursor, description: "Open all incidents in this same snapshot using view=incidents." },
    next_cursor: { ...nullable(cursor), description: "Next page of this view and partition, or null at the end." },
    warnings: { ...strings, description: "duty_snapshot_truncated_narrow_filters indicates a truncated snapshot." },
  }, {
    has_updates: {
      type: "boolean",
      description: "Only for compare=true. A visible count or projected item changed in this view and partition. Rows and observed_at remain frozen.",
    },
  });
  document.paths["/v1/operations/duty-queue"] = {
    get: {
      operationId: "listDutyQueue",
      summary: "Read the prioritized duty queue for one authorized cluster",
      description: "Counts, rows and diagnosis summaries share a bounded snapshot. Each refresh without a cursor creates a snapshot. Only three are retained per tenant and subject. Active results exclude merged and suppressed incidents. Explicit windows filter update times using current status. Narrow the filters when partial is true.",
      security: [{ oidc: ["rocketmq:read"] }],
      parameters: [
        { $ref: "#/components/parameters/ClusterId" },
        query("limit", { type: "integer", minimum: 1, maximum: 200 }, "Defaults to 8 for overview and 50 for incidents."),
        query("view", { ...view, default: "overview" }, "Overview includes investigations."),
        query("mode", { ...mode, default: "all" }, "Follow covers the latest 24 hours. Supply both from and to only in absolute or calendar mode."),
        query("from", timestamp, "Inclusive start. Required in absolute and calendar modes."),
        query("to", timestamp, "Required end, inclusive in absolute mode and exclusive in calendar mode."),
        query("owner", filter, "Exact incident owner. Assignment alone does not acknowledge an incident."),
        query("resource", filter, "Exact resource key."),
        query("severity", severity, "Incident severity. Investigations have no severity."),
        query("status", status, "Exact workflow status within the selected view and history setting."),
        query("history", { type: "boolean", default: false }, "Select only resolved or escalated incidents and closed or promoted investigations. No carry-over."),
        query("cursor", cursor, "Opaque page handle. Repeat the same filters and view, except when using incidents_cursor. Omit limit to reuse the frozen page size. Refresh after expiry or a scope change."),
        query("compare", { type: "boolean", default: false }, "With a follow-mode cursor, compare the bounded result without allocating a snapshot or disclosing changes."),
        query("preserve_cursor", cursor, "On a fresh active follow read, reauthorize and retain this same-filter root page within the three-snapshot limit. Does not extend its deadline. Cannot be combined with cursor, compare or history."),
      ],
      responses: {
        200: {
          ...response("DutyQueuePage", "Authorized duty counts and snapshot page"),
          headers: { "Cache-Control": { schema: { const: "private, no-store" } } },
        },
        400: error, 401: error, 403: error,
        409: response("ErrorEnvelope", "Snapshot expired, unknown cursor or query mismatch. Discard the cursor and start a fresh read."),
        503: error,
      },
    },
  };
}
