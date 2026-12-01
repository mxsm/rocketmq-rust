import { workflowSnapshot } from "@/features/release-management/GithubWorkflowContext";
import type { GithubWorkflowPage, IncidentHandoffPage, IncidentTopologyView, IncidentView, TimelineEvent } from "@/api/types";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { notificationAttempt } from "./notificationAttempt";
import type { ActionReadinessView, NameserverRouteHistory } from "@/api/types";
import { loggerQualificationSummary } from "./actionReadinessPresentation";

/** Mounted inside the incident's ObjectScopeBoundary after both object and route agree. */
export function IncidentSummaryTool({ view, topology, timeline, handoffs, github, readiness, routeHistory }: {
  routeHistory?: NameserverRouteHistory;
  readiness?: ActionReadinessView;
  handoffs?: IncidentHandoffPage;
  github?: GithubWorkflowPage;
  view: IncidentView;
  topology?: IncidentTopologyView;
  timeline: TimelineEvent[];
}) {
  const { incident } = view;
  const revisions = view.diagnosis_revisions.filter((revision) => revision.incident_id === incident.id);
  const latest = revisions.at(-1);
  const graph = topology?.incident_id === incident.id ? topology : undefined;
  const attempts = { receiver_accepted: 0, failed: 0, retry_scheduled: 0, unverified: 0 };
  const signedReceipts = new Set<string>();
  const acknowledgedDeliveries = new Set<string>();
  for (const event of timeline) {
    if (event.incident_id !== incident.id || event.cluster_id !== incident.cluster_id || event.tenant_id !== incident.tenant_id) continue;
    if (event.event_type === "notification_receiver_receipt" && event.actor.subject === "system:notification-receipt" &&
        typeof event.details.delivery_id === "string") signedReceipts.add(event.details.delivery_id);
    const metadata = event.details.metadata;
    if (event.event_type === "incident_acknowledge" && metadata && typeof metadata === "object" &&
        "delivery_id" in metadata && typeof metadata.delivery_id === "string") acknowledgedDeliveries.add(metadata.delivery_id);
    const outcome = notificationAttempt(event);
    if (outcome) attempts[outcome]++;
  }
  usePageSnapshot("get_incident_summary",
    "Read the open incident's status, diagnosis revisions, evidence counts, topology, notification attempts, handoffs and available NameServer route history counts.",
    incident.id,
    {
      id: incident.id,
      status: incident.status,
      severity: incident.severity ?? null,
      logger_qualification: readiness?.binding.incident_id === incident.id &&
        readiness.binding.cluster_id === incident.cluster_id && readiness.binding.tenant_id === incident.tenant_id &&
        readiness.binding.diagnosis_revision_id === latest?.id ? loggerQualificationSummary(readiness) : null,
      updated_at: incident.updated_at,
      revision_count: revisions.length,
      latest_revision: latest?.revision ?? null,
      evidence_count: new Set(revisions.flatMap((revision) => revision.evidence_ids)).size,
      ...(routeHistory && { nameserver_route_history: {
        state: routeHistory.state,
        sample_count: routeHistory.points.length,
        peer_count: new Set(routeHistory.points.flatMap(point => point.peers.map(peer => peer.peer_id))).size,
        current_peer_count: routeHistory.current?.peers.length ?? null,
        truncated: routeHistory.truncated,
        retained_from: routeHistory.retained_from,
        retained_until: routeHistory.retained_until,
      } }),
      topology_nodes: graph?.nodes.length ?? null,
      topology_edges: graph?.edges.length ?? null,
      notification_attempts: attempts,
      github_workflows: workflowSnapshot(github),
      signed_receipt_delivery_count: signedReceipts.size,
      human_acknowledged_delivery_count: acknowledgedDeliveries.size,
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
