import type { DutyDiagnosisSummary, IncidentView } from "@/api/types";
import type { IncidentInboxRow } from "./incidentQueue";

const knownGaps = [
  "no_diagnosis", "evidence_unavailable", "observation_in_future",
  "unknown_freshness_policy", "incomplete_evidence", "evidence_stale",
] as const;
type QualityGap = (typeof knownGaps)[number] | "summary_missing" | "unverified";

export interface IncidentQuality {
  revisions: number | null;
  partial: boolean | null;
  stale: boolean | null;
  coveragePartial: boolean | null;
  gaps: QualityGap[];
}

const missing: IncidentQuality = {
  revisions: null, partial: null, stale: null, coveragePartial: null, gaps: ["summary_missing"],
};

/** Current through the inclusive evidence deadline, independently of the page expiry. */
export function summaryQuality(summary: DutyDiagnosisSummary | null | undefined, now: number): IncidentQuality {
  if (!summary) return missing;
  const count = summary.revision_count;
  const observed = Date.parse(summary.observed_at ?? "");
  const until = Date.parse(summary.valid_until ?? "");
  const sources = Array.isArray(summary.source_gaps) ? summary.source_gaps : null;
  const expired = (Number.isFinite(until) && now > until) || sources?.includes("evidence_stale");
  const revisions = !expired && typeof count === "number" && Number.isSafeInteger(count) && count >= 0
    ? count : null;
  const known = revisions !== null && revisions > 0;
  const partial = known && typeof summary.latest_diagnosis_partial === "boolean"
    ? summary.latest_diagnosis_partial : null;
  const stale = expired ? true : known && observed <= now && until >= now ? false : null;
  // Unknown upstream diagnostics can contain internal identifiers. Only emit public codes.
  const gaps = new Set<QualityGap>();
  for (const source of sources ?? []) {
    gaps.add(knownGaps.find((code) => code === source) ?? "unverified");
  }
  if (expired) gaps.add("evidence_stale");
  if (revisions === 0) gaps.add("no_diagnosis");
  if (!gaps.size && (!sources || partial === null || stale === null)) gaps.add("unverified");
  return {
    revisions,
    partial,
    stale,
    coveragePartial: revisions === 0 || !sources || gaps.has("unverified") ? null :
      gaps.has("incomplete_evidence") || gaps.has("evidence_unavailable"),
    gaps: [...gaps],
  };
}

export function incidentQuality(row: IncidentInboxRow, now: number): IncidentQuality {
  if ("diagnosis_summary" in row) return summaryQuality(row.diagnosis_summary, now);
  return legacyQuality(row);
}

export function legacyQuality(row?: IncidentView): IncidentQuality {
  // A legacy detail can omit revisions. Its list length cannot establish
  // the total count, and event time cannot establish evidence freshness.
  const revisions = row?.diagnosis_revisions;
  if (!Array.isArray(revisions) || !revisions.length) return missing;
  const latest = revisions.reduce((a, b) => a.revision > b.revision ? a : b);
  return {
    revisions: null,
    partial: typeof latest.partial === "boolean" ? latest.partial : null,
    stale: null,
    coveragePartial: null,
    gaps: ["unknown_freshness_policy"],
  };
}

export function qualityFields(quality: IncidentQuality) {
  return {
    revision_count: quality.revisions,
    partial: quality.partial,
    stale: quality.stale,
    coverage_partial: quality.coveragePartial,
    source_gaps: quality.gaps,
  };
}
