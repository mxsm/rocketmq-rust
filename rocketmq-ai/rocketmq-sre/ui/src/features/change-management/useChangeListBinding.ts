import { useCallback, useState } from "react";

import { useAuth } from "@/auth/AuthContext";

/** A list may remain on screen while a different cluster or filter is loading. */
export function useChangeListBinding(clusterId: string, ...filters: (string | number)[]) {
  const { session, hasClusterScope } = useAuth();
  const key = JSON.stringify([session?.tenantId, session?.subject, clusterId, ...filters]);
  const [loaded, setLoaded] = useState<{ key: string; partial: boolean }>();
  const acceptPage = useCallback((page: { partial: boolean }) => {
    setLoaded({ key, partial: page.partial });
  }, [key]);
  return {
    acceptPage,
    loaded: session && hasClusterScope(clusterId) && loaded?.key === key ? loaded : undefined,
  };
}
