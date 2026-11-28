import type { IncidentTopologyView, IncidentView } from "@/api/types";
import { usePageSnapshot } from "@/webmcp/usePageTool";

/** Mounted inside the incident's ObjectScopeBoundary after both object and route agree. */
export function IncidentSummaryTool({ view, topology }: {
  view: IncidentView;
  topology?: IncidentTopologyView;
}) {
  const { incident } = view;
  const revisions = view.diagnosis_revisions.filter((revision) => revision.incident_id === incident.id);
  const latest = revisions.at(-1);
  const graph = topology?.incident_id === incident.id ? topology : undefined;
  usePageSnapshot("get_incident_summary",
    "Read the open incident's status, diagnosis revisions, evidence counts and observed topology.",
    incident.id,
    {
      id: incident.id,
      status: incident.status,
      severity: incident.severity ?? null,
      updated_at: incident.updated_at,
      revision_count: revisions.length,
      latest_revision: latest?.revision ?? null,
      evidence_count: new Set(revisions.flatMap((revision) => revision.evidence_ids)).size,
      topology_nodes: graph?.nodes.length ?? null,
      topology_edges: graph?.edges.length ?? null,
      partial: !graph || graph.partial || !!latest?.partial || revisions.length !== view.diagnosis_revisions.length,
    },
  );
  return null;
}
