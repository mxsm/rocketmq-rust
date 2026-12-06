// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

export function extendInvestigationMeasurements({ document, operation, pathParameter, uuid }) {
  const schemas = document.components.schemas;
  const stamp = { type: "string", format: "date-time" };
  const uint = { type: "integer", minimum: 0 };
  const amount = { ...uint, maximum: Number.MAX_SAFE_INTEGER };
  const source = { type: "string", minLength: 1, maxLength: 160, pattern: "^[A-Za-z0-9_./:-]+$" };
  const numberText = { type: "string", pattern: "^[0-9]+$" };
  const bool = { type: "boolean" };
  const ref = (name) => ({ $ref: "#/components/schemas/" + name });
  const nullable = (schema) => ({ oneOf: [schema, { type: "null" }] });
  const object = (properties) => ({
    type: "object",
    required: Object.keys(properties),
    additionalProperties: false,
    properties,
  });
  const variant = (kind, fields) => object({ kind: { const: kind }, ...fields });
  const binding = object({ execution_id: uuid, plan_step_id: uuid, population_ref: source });
  const sli = variant("workload_sli", {
    objective_ref: source,
    window_start: stamp,
    window_end: stamp,
    good: uint,
    total: uint,
    target_basis_points: { type: "integer", minimum: 1, maximum: 10000 },
  });
  sli.properties.execution = nullable(object({ binding, phase: { enum: ["baseline", "outcome"] } }));
  schemas.InvestigationMeasurementFact = {
    oneOf: [
      variant("useful_evidence", { evidence_id: uuid }),
      sli,
      variant("workload_inapplicable", { binding, objective_ref: source, reason: { const: "isolated_diagnostic_target" } }),
      variant("operator_time", { from: stamp, to: stamp }),
      variant("provider_invoice", { as_of: stamp, usd_micros: amount }),
      variant("actionability", { actionable: bool }),
    ],
  };
  const fact = ref("InvestigationMeasurementFact");
  schemas.RecordInvestigationMeasurement = object({
    cluster_id: uuid,
    investigation_id: uuid,
    source_ref: source,
    fact,
  });
  schemas.InvestigationMeasurementReceipt = object({
    id: uuid,
    investigation_id: uuid,
    source_ref: source,
    fact,
    recorded_by: { type: "string" },
    effective_at: stamp,
    recorded_at: stamp,
  });
  schemas.InvestigationMeasurementHistory = object({
    tenant_id: uuid,
    cluster_id: uuid,
    investigation_id: uuid,
    items: { type: "array", maxItems: 100, items: ref("InvestigationMeasurementReceipt") },
    truncated: bool,
  });
  schemas.InvestigationCaseMeasures = object({
    investigation_id: uuid,
    opened_at: stamp,
    useful_after_seconds: nullable(uint),
    recovered_after_seconds: nullable(uint),
    operator_seconds: nullable(uint),
    billed_usd_micros: nullable(amount),
    actionable: nullable(bool),
  });
  schemas.InvestigationMeasurementSummary = object({
    investigations: uint,
    useful_evidence_cases: uint,
    useful_p50_seconds: nullable(uint),
    useful_p90_seconds: nullable(uint),
    recovered_cases: uint,
    recovery_p50_seconds: nullable(uint),
    measured_effort_cases: uint,
    measured_operator_seconds: nullable(uint),
    adjudicated_cases: uint,
    actionable_cases: uint,
    actionable_cases_with_invoice: uint,
    billed_cases: uint,
    observed_billed_usd_micros: nullable(numberText),
    usd_micros_per_actionable_case: nullable(numberText),
  });
  schemas.InvestigationMeasurementReport = object({
    tenant_id: uuid,
    cluster_id: uuid,
    from: stamp,
    to: stamp,
    observed_at: stamp,
    summary: ref("InvestigationMeasurementSummary"),
    cases: { type: "array", maxItems: 100, items: ref("InvestigationCaseMeasures") },
    cases_truncated: bool,
  });
  const query = (name, schema) => ({ name, in: "query", required: true, schema });
  document.paths["/v1/finops/measurements"] = {
    get: operation({
      operationId: "getInvestigationMeasurementReport",
      summary: "Read measured outcomes for a scoped investigation cohort",
      parameters: [query("cluster_id", uuid), query("from", stamp), query("to", stamp)],
      responseSchema: "InvestigationMeasurementReport",
    }),
    post: operation({
      operationId: "recordInvestigationMeasurement",
      summary: "Record a sourced investigation measurement",
      bodySchema: "RecordInvestigationMeasurement",
      responseSchema: "InvestigationMeasurementReceipt",
    }),
  };
  document.paths["/v1/finops/measurements/{cluster_id}/{investigation_id}"] = {
    get: operation({
      operationId: "getInvestigationMeasurementHistory",
      summary: "Read the cited observations for an authorized investigation",
      parameters: [pathParameter("cluster_id"), pathParameter("investigation_id")],
      responseSchema: "InvestigationMeasurementHistory",
    }),
  };
}
