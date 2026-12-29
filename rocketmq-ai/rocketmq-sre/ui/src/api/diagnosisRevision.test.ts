import { describe, expect, it } from "vitest";

import { actionReadinessFixture, READINESS_SUBJECT } from "@/features/incidents/test-fixtures/actionReadiness";

import { diagnosisFacts, revisionConfirmation } from "./diagnosisRevision";

describe("diagnosis revision facts", () => {
  const { incident, revision, view } = actionReadinessFixture();
  const statement = "Backlog is growing";
  it("uses a percent once, accepts the old fraction and rejects mixed shapes", () => {
    const facts = diagnosisFacts({ ...revision, hypotheses: [
      { statement, confidence: { percent: 72 }, status: "rejected" },
      { title: statement, confidence: 0.72, status: "future" },
      { statement, confidence: { percent: 1 } },
      { statement, confidence: { percent: 101 } },
      { title: statement, confidence: -1 },
      { statement, confidence: 0.72 },
      { title: statement, confidence: { percent: 72 } },
      { title: " ", confidence: 0.72 },
      { statement, title: statement, confidence: 0.72 },
      null,
    ] });
    expect(facts.hypotheses.map((h) => h.score)).toEqual([72, 72, 1, null, null, null, null, null]);
    expect(facts.hypotheses.every((h) => h.title === statement)).toBe(true);
    expect(facts.hypotheses[1].status).toBe("unknown");
    expect(facts.counter).toEqual([]);
  });

  it("scopes confirmation to the owner and the current revision, independently of incident status", () => {
    const active = { ...revision, status: "monitoring" as const };
    const session = { tenantId: incident.tenant_id, subject: READINESS_SUBJECT };
    expect(revisionConfirmation(active, incident, session, view)).toBe(true);
    for (const field of ["tenant_id", "actor_subject", "cluster_id", "incident_id", "diagnosis_revision_id", "latest_diagnosis_revision_id"]) {
      expect(revisionConfirmation(active, incident, session, {
        ...view, binding: { ...view.binding, [field]: "other" },
      })).toBeNull();
    }
    expect(revisionConfirmation({ ...active, id: "next" }, incident, session, view)).toBeNull();
    expect(revisionConfirmation(active, incident, session)).toBeNull();
    expect(revisionConfirmation(active, incident, session, {
      ...view, diagnosis: { ...view.diagnosis, is_confirmed: false },
    })).toBe(false);
  });
});
