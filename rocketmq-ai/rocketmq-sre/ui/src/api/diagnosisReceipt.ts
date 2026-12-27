import type {
  DiagnosisDispatch,
  DiagnosisReceipt,
  DiagnosisResponse,
  IncidentStatus,
} from "./types";

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function uuid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu.test(value)
  );
}

function unsigned(value: unknown, max: number): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= max;
}

type Check = (value: unknown) => boolean;

// Each v1 object has all fields required and additionalProperties disabled.
// Keep the validators exhaustive when the generated wire types change.
function matches<T>(value: unknown, checks: Record<keyof T, Check>): value is T {
  if (!record(value)) return false;
  const fields = Object.keys(checks) as Array<keyof T & string>;
  return (
    Object.keys(value).length === fields.length &&
    fields.every((field) => Object.hasOwn(value, field) && checks[field](value[field]))
  );
}

const nonempty: Check = (value) => typeof value === "string" && value.trim().length > 0;
const counter: Check = (value) => unsigned(value, 255);
const tokens: Check = (value) => unsigned(value, 0xffffffff);
const readOnly: Check = (value) => value === false;

function budget(value: unknown) {
  return matches<DiagnosisResponse["budget"]>(value, {
    tool_calls_used: counter,
    tool_calls_limit: counter,
    query_retries_used: counter,
    query_retries_limit: counter,
    schema_repairs_used: counter,
    schema_repairs_limit: counter,
    model_input_tokens: tokens,
    model_output_tokens: tokens,
  });
}

const statuses: Record<IncidentStatus, true> = {
  new: true, collecting: true, diagnosing: true, needs_evidence: true,
  monitoring: true, resolved: true, escalated: true,
};

function revision(value: unknown, incidentId: string) {
  return matches<DiagnosisResponse["revision"]>(value, {
    id: uuid,
    incident_id: (id) => id === incidentId,
    revision: (n) => unsigned(n, 0xffffffff) && n > 0,
    status: (status) => typeof status === "string" && Object.hasOwn(statuses, status),
    rule_result: record,
    hypotheses: Array.isArray,
    evidence_ids: (ids) => Array.isArray(ids) && ids.every(uuid),
    primary_model_invocation_id: (id) => id === null || uuid(id),
    execution_eligible: readOnly,
    partial: (flag) => typeof flag === "boolean",
    created_at: (time) =>
      typeof time === "string" &&
      /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/u.test(time) &&
      Number.isFinite(Date.parse(time)),
  });
}

// The POST can already have committed when decoding fails. Only a scoped read
// can recover an uncertain outcome. Never infer a dispatch from a missing field.
export function isDiagnosisReceipt(value: unknown, incidentId: string): value is DiagnosisReceipt {
  if (!record(value) || !uuid(incidentId)) return false;
  const sameIncident: Check = (id) => id === incidentId;
  switch (value.schema_version) {
    case "rocketmq-sre.diagnosis-dispatch.v1":
      return matches<DiagnosisDispatch>(value, {
        schema_version: (version) => version === "rocketmq-sre.diagnosis-dispatch.v1",
        incident_id: sameIncident,
        execution_eligible: readOnly,
        status: (status) => status === "queued",
        correlation_id: uuid,
      });
    case "rocketmq-sre.diagnosis.v1":
      return matches<DiagnosisResponse>(value, {
        schema_version: (version) => version === "rocketmq-sre.diagnosis.v1",
        incident_id: sameIncident,
        execution_eligible: readOnly,
        revision: (item) => revision(item, incidentId),
        pack_id: nonempty,
        mode: (mode) => mode === "rules_only" || mode === "model_assisted",
        reason: nonempty,
        budget,
      });
    default:
      return false;
  }
}
