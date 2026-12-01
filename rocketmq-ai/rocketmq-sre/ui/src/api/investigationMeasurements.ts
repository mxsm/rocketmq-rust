import type { ApiRequestContext } from "@/auth/AuthContext";
import { apiQuery, apiRequest } from "./client";
import type { components } from "./generated";

type Schemas = components["schemas"];
export type MeasurementReport = Schemas["InvestigationMeasurementReport"];
export type MeasurementHistory = Schemas["InvestigationMeasurementHistory"];
export type MeasurementFact = Schemas["InvestigationMeasurementFact"];
export type MeasurementReceipt = Schemas["InvestigationMeasurementReceipt"];

export function measurementSnapshot(report: MeasurementReport) {
  const s = report.summary;
  return {
    cluster_id: report.cluster_id,
    observed_at: report.observed_at,
    investigations: s.investigations,
    useful_evidence_cases: s.useful_evidence_cases,
    useful_p50_seconds: s.useful_p50_seconds,
    useful_p90_seconds: s.useful_p90_seconds,
    recovered_cases: s.recovered_cases,
    recovery_p50_seconds: s.recovery_p50_seconds,
    measured_effort_cases: s.measured_effort_cases,
    measured_operator_seconds: s.measured_operator_seconds,
    adjudicated_cases: s.adjudicated_cases,
    actionable_cases: s.actionable_cases,
    billed_cases: s.billed_cases,
    actionable_cases_with_invoice: s.actionable_cases_with_invoice,
    observed_billed_usd_micros: s.observed_billed_usd_micros,
    usd_micros_per_actionable_case: s.usd_micros_per_actionable_case,
  };
}

export function getMeasurementReport(
  auth: ApiRequestContext,
  clusterId: string,
  from: string,
  to: string,
  signal: AbortSignal,
) {
  return apiRequest<MeasurementReport>(apiQuery("/v1/finops/measurements", { cluster_id: clusterId, from, to }), {
    auth,
    signal,
  });
}

export function getMeasurementHistory(
  auth: ApiRequestContext,
  clusterId: string,
  investigationId: string,
  signal: AbortSignal,
) {
  const path = [
    "/v1/finops/measurements",
    encodeURIComponent(clusterId),
    encodeURIComponent(investigationId),
  ].join("/");
  return apiRequest<MeasurementHistory>(path, { auth, signal });
}

export function recordMeasurement(auth: ApiRequestContext, body: Schemas["RecordInvestigationMeasurement"]) {
  return apiRequest<MeasurementReceipt>("/v1/finops/measurements", { auth, method: "POST", body });
}
