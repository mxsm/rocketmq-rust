import type { PageToolSession } from "@/webmcp/usePageTool";

export { canReadEnterprise } from "@/api/enterpriseAccess";

export function includesRecord(session: PageToolSession | undefined, row: { tenant_id: string; cluster_id?: string }) {
  return session?.tenantId === row.tenant_id && (!row.cluster_id || session.clusterIds.includes(row.cluster_id));
}
