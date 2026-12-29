import { useCallback } from "react";

import { qualityFields, summaryQuality } from "@/features/incidents/incidentQuality";
import { usePageSnapshot, usePageTool } from "@/webmcp/usePageTool";

import type { DutyQueueState } from "./useDutyQueue";

export function useDutyTools(queue: DutyQueueState, home: boolean) {
  const { page, key, fetch, cursor } = queue;
  const rows = page?.items.slice(0, 8) ?? [];
  const binding = page && !queue.error ? key : undefined;
  usePageSnapshot("get_duty_overview",
    "Read visible counts and the first eight prioritized duty items in the selected scope.",
    home ? binding : undefined,
    home && page ? {
      investigation_count: rows.filter(row => row.kind === "investigation").length,
      incident_count: rows.filter(row => row.kind === "incident").length,
      pending_evidence_count: rows.filter(row => row.status === "needs_evidence").length,
      observed_at: page.observed_at,
      partial: page.partial,
      has_more: page.partial || !!page.next_cursor || page.items.length > rows.length,
      items: rows.map(({ id, kind, status, updated_at }) => ({ id, type: kind, status, updated_at })),
    } : undefined,
  );
  const readQueue = useCallback(async (signal: AbortSignal, version: "v1" | "v2") => {
    const current = await fetch(signal, cursor);
    const now = Date.now();
    if (Date.parse(current.expires_at) <= now) throw new Error("Snapshot expired.");
    const visible = current.items.filter(row => row.kind === "incident");
    return {
      ...(version === "v2" && { schema_version: "rocketmq-sre.incident-queue.v2" }),
      observed_at: current.observed_at,
      partial: current.partial,
      has_more: current.partial || visible.length > 25 || !!current.next_cursor,
      incidents: visible.slice(0, 25).map(row => {
        const fields = { id: row.id, status: row.status, severity: row.severity, updated_at: row.updated_at };
        const quality = summaryQuality(row.diagnosis_summary, now);
        if (version === "v2") return { ...fields, ...qualityFields(quality) };
        const { partial, stale } = quality;
        if (partial === null || stale === null) throw new Error("Evidence quality unavailable.");
        return { ...fields, partial, stale };
      }),
    };
  }, [fetch, cursor]);
  const read = useCallback((signal: AbortSignal) => readQueue(signal, "v1"), [readQueue]);
  const readV2 = useCallback((signal: AbortSignal) => readQueue(signal, "v2"), [readQueue]);
  usePageTool({
    name: "list_incident_queue",
    description: "Reauthorize the current filters and read up to 25 incidents. Live reads have their own observed_at. Frozen pages retain their watermark. Select v2 for nullable quality, revision counts and source gaps.",
    bindingKey: home ? undefined : binding,
    read,
    readV2,
    unavailableMessage: "The scoped incident queue is unavailable.",
  });
}
