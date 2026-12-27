import type { ActionReadinessView, DiagnosisRevision, Incident } from "./types";

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

const states = new Set(["supported", "contradicted", "rejected", "inconclusive", "unknown"]);

function hypothesis(raw: unknown) {
  if (!object(raw)) return [];
  const modern = typeof raw.statement === "string" && raw.statement.trim() !== "";
  const title = (modern ? String(raw.statement) : typeof raw.title === "string" ? raw.title : "").trim();
  if (!title) return [];
  const structured = modern && !("title" in raw) && object(raw.confidence);
  const value = structured && object(raw.confidence) ? raw.confidence.percent
    : !("statement" in raw) ? raw.confidence : null;
  const score = typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= (structured ? 100 : 1)
    ? Math.round(structured ? value : value * 100) : null;
  const status = typeof raw.status === "string" && states.has(raw.status) ? raw.status : "unknown";
  return [{ title, score, status }];
}

/** Only references explicitly bound to this revision can leave the adapter. */
export function diagnosisFacts(revision: DiagnosisRevision) {
  const visible = new Set<string>(Array.isArray(revision.evidence_ids)
    ? revision.evidence_ids.filter(id => typeof id === "string" && id.trim() && id === id.trim()) : []);
  const findings = revision.rule_result?.findings;
  const collect = (field: string, relation: string) => {
    const ids = new Set<string>();
    for (const item of Array.isArray(findings) ? findings : []) {
      if (!object(item) || !Array.isArray(item[field])) continue;
      for (const ref of item[field]) {
        if (object(ref) && ref.relation === relation && typeof ref.evidence_id === "string" && visible.has(ref.evidence_id)) {
          ids.add(ref.evidence_id);
        }
      }
    }
    return [...ids];
  };
  const support = collect("supporting_evidence", "supports");
  const counter = collect("counter_evidence", "contradicts");
  const linked = new Set([...support, ...counter]);
  return {
    hypotheses: Array.isArray(revision.hypotheses) ? revision.hypotheses.flatMap(hypothesis) : [],
    support, counter, other: [...visible].filter(id => !linked.has(id)), count: visible.size,
  };
}

/** Readiness must already pass the action and evidence binding checks before publication. */
export function revisionConfirmation(
  revision: DiagnosisRevision | undefined,
  incident: Incident | undefined,
  session: { tenantId: string; subject: string } | undefined | null,
  view?: ActionReadinessView,
): boolean | null {
  const binding = view?.binding;
  if (!revision || !incident || !session?.subject || !binding ||
      !view.diagnosis?.is_current || typeof view.diagnosis.is_confirmed !== "boolean" ||
      session.tenantId !== incident.tenant_id || binding.tenant_id !== incident.tenant_id ||
      binding.actor_subject !== session.subject || binding.cluster_id !== incident.cluster_id ||
      revision.incident_id !== incident.id || binding.incident_id !== incident.id ||
      binding.diagnosis_revision_id !== revision.id || binding.latest_diagnosis_revision_id !== revision.id) return null;
  return view.diagnosis.is_confirmed;
}
