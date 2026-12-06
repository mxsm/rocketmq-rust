import { type PropsWithChildren, useMemo } from "react";

import { useAuth } from "@/auth/AuthContext";
import { rolloutDomains, type RolloutSource } from "@/webmcp/rollout";
import { PageToolBoundary } from "@/webmcp/usePageTool";

/** Route tests explicitly enroll their fixture identity; the application uses the HTTP policy. */
export function PilotPageToolBoundary({ children }: PropsWithChildren) {
  const tenant = useAuth().session?.tenantId;
  const policy = useMemo<RolloutSource>(() => ({
    current: () => ({ enabled: true, domains: rolloutDomains, tenants: tenant ? [tenant.toLowerCase()] : [] }),
    subscribe: () => () => {},
  }), [tenant]);
  return <PageToolBoundary policy={policy}>{children}</PageToolBoundary>;
}
