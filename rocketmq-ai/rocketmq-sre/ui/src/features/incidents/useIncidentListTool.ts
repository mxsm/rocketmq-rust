import { useCallback } from "react";

import type { CollectionEnvelope, IncidentView } from "@/api/types";
import { usePageTool } from "@/webmcp/usePageTool";

import {
  incidentIsStale,
  latestDiagnosisIsPartial,
} from "./incidentPresentation";

type ReadIncidents = (
  signal: AbortSignal,
) => Promise<CollectionEnvelope<IncidentView>>;

export function useIncidentListTool(
  scopeKey: string | undefined,
  read: ReadIncidents,
  selectVisible: (items: IncidentView[]) => IncidentView[],
) {
  const readQueue = useCallback(
    async (signal: AbortSignal) => {
      const result = await read(signal);
      signal.throwIfAborted();
      const visible = selectVisible(result.items);
      const observed = new Date(result.observed_at);
      return {
        observed_at: result.observed_at,
        partial: result.partial,
        has_more: visible.length > 25 || Boolean(result.next_cursor),
        incidents: visible.slice(0, 25).map((view) => ({
          id: view.incident.id,
          status: view.incident.status,
          severity: view.incident.severity ?? null,
          updated_at: view.incident.updated_at,
          partial: latestDiagnosisIsPartial(view),
          stale: incidentIsStale(view, observed),
        })),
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
