import type { IncidentHandoffPage, IncidentTopologyView, IncidentView, TimelineEvent } from "@/api/types";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { notificationAttempt } from "./notificationAttempt";

/** Mounted inside the incident's ObjectScopeBoundary after both object and route agree. */
export function IncidentSummaryTool({ view, topology, timeline, handoffs }: {
  handoffs?: IncidentHandoffPage;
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
    "Read the open incident's status, diagnosis revisions, evidence counts, topology and recorded notification attempts and handoffs.",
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
      handoffs: handoffs?.versions.map((entry) => ({
        handoff_id: entry.handoff_id, event_id: entry.event_id, version: entry.version, kind: entry.kind,
        occurred_at: entry.occurred_at, next_check_at: entry.notes.next_check_at, accepted_at: entry.accepted_at ?? null,
        revision_id: entry.basis?.revision_id ?? null, evidence_count: entry.basis?.evidence_ids.length ?? 0,
        evidence_partial: entry.basis?.evidence_partial ?? null, notification_queued: !!entry.delivery_id,
      })) ?? null,
      handoff_history_has_more: handoffs ? !!handoffs.next_before : null,
      partial: !handoffs || timeline.length !== view.timeline.length || !graph || graph.partial || !!latest?.partial ||
        revisions.length !== view.diagnosis_revisions.length,
    },
  );
  return null;
}
