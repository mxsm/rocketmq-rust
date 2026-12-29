import { useCallback } from "react";

import { usePageTool } from "@/webmcp/usePageTool";

import { incidentQuality, qualityFields } from "./incidentQuality";
import type { IncidentInboxPage, IncidentInboxRow } from "./incidentQueue";

type ReadIncidents = (
  signal: AbortSignal,
) => Promise<IncidentInboxPage>;

export function useIncidentListTool(
  scopeKey: string | undefined,
  read: ReadIncidents,
  selectVisible: (items: IncidentInboxRow[]) => IncidentInboxRow[],
) {
  const readQueue = useCallback(
    async (signal: AbortSignal, version: "v1" | "v2") => {
      const result = await read(signal);
      signal.throwIfAborted();
      const visible = selectVisible(result.items);
      const now = Date.now();
      if (result.expires_at && Date.parse(result.expires_at) <= now) throw new Error("Snapshot expired.");
      return {
        ...(version === "v2" && { schema_version: "rocketmq-sre.incident-queue.v2" }),
        observed_at: result.observed_at,
        partial: result.partial,
        has_more: visible.length > 25 || Boolean(result.next_cursor),
        incidents: visible.slice(0, 25).map((view) => {
          const quality = incidentQuality(view, now);
          const fields = {
            id: view.incident.id,
            status: view.incident.status,
            severity: view.incident.severity ?? null,
            updated_at: view.incident.updated_at,
          };
          if (version === "v2") return { ...fields, ...qualityFields(quality) };
          const { partial, stale } = quality;
          if (partial === null || stale === null) throw new Error("Evidence quality unavailable.");
          return { ...fields, partial, stale };
        }),
      };
    },
    [read, selectVisible],
  );
  const readV1 = useCallback((signal: AbortSignal) => readQueue(signal, "v1"), [readQueue]);
  const readV2 = useCallback((signal: AbortSignal) => readQueue(signal, "v2"), [readQueue]);
  usePageTool({
    name: "list_incident_queue",
    description:
      "List up to 25 incidents matching this page's filters in the signed-in operator's current cluster. Defaults to v1 boolean quality flags. Select v2 for nullable flags, revision counts and source gaps.",
    bindingKey: scopeKey,
    read: readV1,
    readV2,
    unavailableMessage: "The scoped incident queue is unavailable.",
  });
}
