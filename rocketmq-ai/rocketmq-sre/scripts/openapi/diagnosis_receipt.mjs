// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

// Phase 1-3 artifacts remain historical inputs. Publish both wire contracts
// in the current document without changing the POST path or operation ID.
export function extendDiagnosisReceipt(document) {
  const schemas = document.components.schemas;
  const ref = (name) => ({ $ref: `#/components/schemas/${name}` });
  const object = (properties) => ({
    type: "object", additionalProperties: false,
    required: Object.keys(properties), properties,
  });
  const uuid = { type: "string", format: "uuid" };
  const counter = { type: "integer", minimum: 0, maximum: 255 };
  const tokens = { type: "integer", minimum: 0, maximum: 4294967295 };
  const nonempty = { type: "string", minLength: 1 };

  schemas.DiagnosisDispatch.properties.schema_version.const = "rocketmq-sre.diagnosis-dispatch.v1";
  schemas.DiagnosisRevision = object({
    id: uuid,
    incident_id: uuid,
    revision: { type: "integer", minimum: 1, maximum: 4294967295 },
    status: ref("Incident__IncidentStatus"),
    rule_result: { type: "object", additionalProperties: true },
    hypotheses: { type: "array", items: {} },
    evidence_ids: { type: "array", items: uuid },
    primary_model_invocation_id: { anyOf: [uuid, { type: "null" }] },
    execution_eligible: { type: "boolean", const: false },
    partial: { type: "boolean" },
    created_at: { type: "string", format: "date-time" },
  });
  schemas.DiagnosisResponse = object({
    schema_version: { type: "string", const: "rocketmq-sre.diagnosis.v1" },
    incident_id: uuid,
    revision: ref("DiagnosisRevision"),
    pack_id: nonempty,
    mode: { type: "string", enum: ["rules_only", "model_assisted"] },
    reason: nonempty,
    budget: object({
      tool_calls_used: counter, tool_calls_limit: counter,
      query_retries_used: counter, query_retries_limit: counter,
      schema_repairs_used: counter, schema_repairs_limit: counter,
      model_input_tokens: tokens, model_output_tokens: tokens,
    }),
    execution_eligible: { type: "boolean", const: false },
  });
  schemas.DiagnosisReceipt = {
    oneOf: [ref("DiagnosisResponse"), ref("DiagnosisDispatch")],
    description: "A completed revision or a historical queued dispatch. Verify the incident ID and revision owner before use. If the outcome is uncertain, read the authorized incident without replaying the POST.",
  };
  const response = document.paths["/v1/incidents/{id}/diagnose"].post.responses[200];
  response.description = "Completed diagnosis or queued read-only diagnosis";
  response.content["application/json"].schema = ref("DiagnosisReceipt");
}
