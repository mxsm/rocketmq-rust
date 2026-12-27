import { ApiError, type SreApi } from "@/api/client";
import type { CollectionEnvelope, DutyIncidentRow, IncidentView } from "@/api/types";

export type IncidentInboxRow = IncidentView | DutyIncidentRow;
export type IncidentInboxPage = CollectionEnvelope<IncidentInboxRow> & {
  expires_at?: string;
  first_cursor?: string | null;
};
export type InboxOrigin = { kind: "duty"; firstCursor?: string } | { kind: "legacy" };

/** Only a missing endpoint on the first page permits a legacy read. */
export async function readIncidentInbox(
  api: SreApi,
  clusterId: string,
  signal: AbortSignal,
  origin?: InboxOrigin,
  cursor?: string,
): Promise<IncidentInboxPage> {
  if (api.listDutyIncidents && origin?.kind !== "legacy") {
    try {
      return await api.listDutyIncidents(clusterId, signal, { cursor: cursor ?? origin?.firstCursor, limit: 50 });
    } catch (error) {
      signal.throwIfAborted();
      if (origin || cursor || !(error instanceof ApiError) || ![404, 405].includes(error.status)) throw error;
    }
  }
  if (origin?.kind === "duty" || cursor?.startsWith("duty.")) {
    throw new ApiError(409, "snapshot_expired", "Duty queue snapshot unavailable.");
  }
  const legacy = await (cursor
    ? api.listIncidents(clusterId, signal, { cursor, limit: 50 })
    : api.listIncidents(clusterId, signal));
  // The offline demo supplies full IncidentViews. Old HTTP lists omit the
  // details and cannot establish counts or freshness from an empty array.
  if (!api.listDutyIncidents) return legacy;
  return { ...legacy, items: legacy.items.map(({ incident }) => ({ incident, diagnosis_summary: null })) };
}

export function summaryQuality(row: Pick<DutyIncidentRow, "diagnosis_summary">, now: number) {
  const summary = row.diagnosis_summary;
  const count = summary?.revision_count;
  const observed = Date.parse(summary?.observed_at ?? "");
  const until = Date.parse(summary?.valid_until ?? "");
  const expired = Number.isFinite(until) && now > until;
  const revisions = !expired && typeof count === "number" && Number.isSafeInteger(count) && count >= 0
    ? count : null;
  const known = revisions !== null && revisions > 0;
  return {
    revisions,
    partial: known && typeof summary?.latest_diagnosis_partial === "boolean"
      ? summary.latest_diagnosis_partial : null,
    stale: expired ? true : known && observed <= now && until >= now ? false : null,
    missing: !summary || !!summary.source_gaps?.length,
  };
}
