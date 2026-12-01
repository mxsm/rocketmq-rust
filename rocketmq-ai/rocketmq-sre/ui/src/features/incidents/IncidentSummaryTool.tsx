import type { IncidentTopologyView, IncidentView, TimelineEvent } from "@/api/types";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { notificationAttempt } from "./notificationAttempt";

/** Mounted inside the incident's ObjectScopeBoundary after both object and route agree. */
export function IncidentSummaryTool({ view, topology, timeline }: {
  view: IncidentView;
  topology?: IncidentTopologyView;
  timeline: TimelineEvent[];
}) {
  const { incident } = view;
  const revisions = view.diagnosis_revisions.filter((revision) => revision.incident_id === incident.id);
  const latest = revisions.at(-1);
  const graph = topology?.incident_id === incident.id ? topology : undefined;
  const attempts = { receiver_accepted: 0, failed: 0, retry_scheduled: 0, unverified: 0 };
  for (const event of timeline) {
    const outcome = notificationAttempt(event);
    if (outcome) attempts[outcome]++;
  }
  usePageSnapshot("get_incident_summary",
    "Read the open incident's status, diagnosis revisions, evidence counts, topology and recorded notification attempts.",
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
      notification_attempts: attempts,
      partial: timeline.length !== view.timeline.length || !graph || graph.partial || !!latest?.partial ||
        revisions.length !== view.diagnosis_revisions.length,
    },
  );
  return null;
}
