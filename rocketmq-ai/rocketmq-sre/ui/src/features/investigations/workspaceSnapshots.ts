import type { ClusterSummary } from "@/api/types";
import type { AsyncResource } from "@/hooks/useAsyncResource";

/** A refresh may retain old data for display while access is being checked. */
export function readySnapshot<T>(resource: AsyncResource<T>): T | undefined {
  return resource.loading || resource.error ? undefined : resource.data;
}

export function belongsToCluster(
  object: { tenant_id: string; cluster_id: string },
  cluster?: Pick<ClusterSummary, "id" | "tenant_id">,
) {
  return !!cluster && object.tenant_id === cluster.tenant_id && object.cluster_id === cluster.id;
}
