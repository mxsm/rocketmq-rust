import { useCallback } from "react";

import { usePageTool } from "@/webmcp/usePageTool";

import {
  incidentIsStale,
  latestDiagnosisIsPartial,
} from "./incidentPresentation";
import { summaryQuality, type IncidentInboxPage, type IncidentInboxRow } from "./incidentQueue";

type ReadIncidents = (
  signal: AbortSignal,
) => Promise<IncidentInboxPage>;

export function useIncidentListTool(
  scopeKey: string | undefined,
  read: ReadIncidents,
  selectVisible: (items: IncidentInboxRow[]) => IncidentInboxRow[],
) {
  const readQueue = useCallback(
    async (signal: AbortSignal) => {
      const result = await read(signal);
      signal.throwIfAborted();
      const visible = selectVisible(result.items);
      const observed = new Date(result.observed_at);
      const now = Date.now();
      if (result.expires_at && Date.parse(result.expires_at) <= now) throw new Error("Snapshot expired.");
      return {
        observed_at: result.observed_at,
        partial: result.partial,
        has_more: visible.length > 25 || Boolean(result.next_cursor),
        incidents: visible.slice(0, 25).map((view) => {
          const { partial, stale } = "diagnosis_revisions" in view
            ? { partial: latestDiagnosisIsPartial(view), stale: incidentIsStale(view, observed) }
            : summaryQuality(view, now);
          // v1 cannot represent an unknown quality flag.
          if (partial === null || stale === null) throw new Error("Evidence quality unavailable.");
          return {
            id: view.incident.id,
            status: view.incident.status,
            severity: view.incident.severity ?? null,
            updated_at: view.incident.updated_at,
            partial,
            stale,
          };
        }),
      };
    },
    [read, selectVisible],
  );
  usePageTool({
    name: "list_incident_queue",
    description:
      "List up to 25 incidents matching this page's filters in the signed-in operator's current cluster. Returns IDs, status, severity and evidence freshness.",
    bindingKey: scopeKey,
    read: readQueue,
    unavailableMessage: "The scoped incident queue is unavailable.",
  });
}
