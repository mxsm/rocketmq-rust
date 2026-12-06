import type {
  CapabilitySnapshot, ClusterHealthReport, ClusterSummary, CollectionEnvelope, InspectionView,
} from "@/api/types";
import { usePageSnapshot, usePageToolSession } from "@/webmcp/usePageTool";

export function InspectionListSnapshot({ clusterId, page }: {
  clusterId: string;
  page?: CollectionEnvelope<InspectionView>;
}) {
  const session = usePageToolSession();
  const rows = page?.items.filter(({ run }) =>
    run.tenant_id === session?.tenantId && run.cluster_id === clusterId);
  usePageSnapshot("list_visible_inspections", "List inspection IDs, states and observation times in the selected cluster.",
    clusterId, session?.clusterIds.includes(clusterId) && rows && page ? {
      observed_at: page.observed_at, partial: page.partial || rows.length !== page.items.length,
      has_more: Boolean(page.next_cursor),
      inspections: rows.map(({ run }) => ({
        id: run.id, status: run.status, partial: run.partial,
        observed_at: run.completed_at ?? run.started_at ?? run.created_at,
      })),
    } : undefined);
  return null;
}

export function InspectionDetailSnapshot({ inspectionId, view, reportAvailable }: {
  inspectionId: string; view?: InspectionView; reportAvailable: boolean;
}) {
  const session = usePageToolSession();
  const run = view?.run;
  const bound = view && run && run.id === inspectionId && session?.tenantId === run.tenant_id &&
    session.clusterIds.includes(run.cluster_id);
  const recommendations = bound ? view.recommendations.filter((item) => item.inspection_run_id === run.id &&
    item.tenant_id === run.tenant_id && item.cluster_id === run.cluster_id) : [];
  usePageSnapshot("get_inspection_summary", "Read the current inspection's stage, findings, recommendation count and report availability.",
    inspectionId, bound ? {
      id: run.id, status: run.status, findings: run.finding_count, recommendations: recommendations.length,
      partial: run.partial || recommendations.length !== view.recommendations.length,
      report_available: reportAvailable || null, observed_at: run.completed_at ?? run.started_at ?? run.created_at,
    } : undefined);
  return null;
}

export function ClusterSnapshot({ cluster, capability, health }: {
  cluster: ClusterSummary; capability?: CapabilitySnapshot; health?: ClusterHealthReport;
}) {
  const session = usePageToolSession();
  const allowed = session?.tenantId === cluster.tenant_id && session.clusterIds.includes(cluster.id);
  const capabilities = capability?.cluster_id === cluster.id ? capability : undefined;
  const currentHealth = health?.tenant_id === cluster.tenant_id && health.cluster_id === cluster.id ? health : undefined;
  usePageSnapshot("get_cluster_snapshot", "Read the selected cluster's recorded protocol, read-only capability and health observations.",
    cluster.id, allowed && (capabilities || currentHealth) ? {
      cluster_id: cluster.id, version: cluster.rocketmq_version, state: cluster.state,
      protocol_version: capabilities?.protocol_version ?? null,
      read_only_confirmed: capabilities?.mutation_supported === false ? true : null,
      capability_observed_at: capabilities?.observed_at ?? null,
      health: currentHealth?.status ?? null, health_data_quality: currentHealth?.data_quality ?? null,
      health_observed_at: currentHealth?.observed_at ?? null,
      stale: currentHealth ? currentHealth.data_quality === "stale" : null,
      partial: !capabilities || !currentHealth || currentHealth.data_quality !== "complete",
    } : undefined);
  return null;
}
