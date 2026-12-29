import {
  createContext,
  createElement,
  type PropsWithChildren,
  useCallback,
  useContext,
  useLayoutEffect,
  useRef,
} from "react";
import { useLocation } from "react-router-dom";

import { useAuth } from "@/auth/AuthContext";
import type { AuthSession } from "@/auth/AuthContext";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { useSreData } from "@/data/SreDataContext";
import { boundedSnapshot, type PageToolDefinition } from "./contracts";
import { nativeModelContext, registerPageTool } from "./native";

import { navigationForPath } from "@/layouts/navigation";
import { recordActivity } from "./activity";
import { browserRollout, permitsTool, rolloutDomains, type RolloutDomain, type RolloutSource } from "./rollout";

export type PageToolSession = Pick<AuthSession, "tenantId" | "clusterIds" | "roles">;
const PageToolContext = createContext<{
  key: string; session: PageToolSession; expiresAt?: number; domain: RolloutDomain; policy: RolloutSource;
} | undefined>(undefined);

export function usePageToolSession() {
  return useContext(PageToolContext)?.session;
}

export function PageToolBoundary({ children, policy = browserRollout }: PropsWithChildren<{ policy?: RolloutSource }>) {
  const { status, session, mode } = useAuth();
  const scope = useWorkspaceScope();
  const { demoMode } = useSreData();
  const location = useLocation();
  const ready = status === "authenticated" && !!session?.subject && !!session.tenantId &&
    session.clusterIds.length > 0 && !scope.invalid && !!scope.scopeKey &&
    (!scope.clusterId || session.clusterIds.includes(scope.clusterId)) &&
    (session.expiresAt === undefined || session.expiresAt * 1000 > Date.now());
  const group = navigationForPath(location.pathname).id;
  const domain = rolloutDomains.find((id) => id === group);
  const owner = ready && domain ? {
    policy, domain,
    session: { tenantId: session.tenantId, clusterIds: session.clusterIds, roles: session.roles },
    key: JSON.stringify([
      session.tenantId, session.subject, [...session.roles].sort(), [...session.clusterIds].sort(),
      mode, demoMode, scope.scopeKey, location.pathname, location.search,
    ]),
    expiresAt: session.expiresAt,
  } : undefined;
  return createElement(PageToolContext.Provider, { value: owner }, children);
}

/** A page must supply its actual authorized read scope, including page-local filters. */
export function usePageTool({
  name, description, bindingKey, read, readV2, unavailableMessage, untrustedContentHint,
}: PageToolDefinition) {
  const owner = useContext(PageToolContext);
  const ownerKey = owner?.key;
  const expiresAt = owner?.expiresAt;
  const domain = owner?.domain;
  const policy = owner?.policy;
  const tenant = owner?.session.tenantId;
  useLayoutEffect(() => {
    if (!ownerKey || !bindingKey || !tenant || !domain || !policy) return;
    const context = nativeModelContext();
    if (!context) return;
    const permitted = () => permitsTool(policy.current(), domain, tenant, name);
    let registration: AbortController | undefined;
    const applyPolicy = () => {
      if (!permitted()) {
        registration?.abort();
        registration = undefined;
        return;
      }
      if (registration) return;
      const current = new AbortController();
      registration = current;
      void registerPageTool(context, {
        name, description, bindingKey, read, readV2, unavailableMessage, untrustedContentHint,
      }, current.signal, expiresAt, permitted, (outcome, elapsedMs) => recordActivity(domain, name, outcome, elapsedMs))
        .then(() => { if (!current.signal.aborted) recordActivity(domain, name, "registered"); })
        .catch(() => {
          if (!current.signal.aborted) recordActivity(domain, name, "registration_failed");
          current.abort();
        });
    };
    const stop = policy.subscribe(applyPolicy);
    applyPolicy();
    return () => {
      registration?.abort();
      stop();
    };
  }, [bindingKey, description, domain, expiresAt, name, ownerKey, policy, read, readV2, tenant, unavailableMessage, untrustedContentHint]);
}

/** Pass undefined until a successful snapshot belongs to the current page selection. */
export function usePageSnapshot(
  name: string, description: string, bindingKey: string | undefined, snapshot: object | undefined,
) {
  const domain = useContext(PageToolContext)?.domain;
  const committed = useRef<object | undefined>(undefined);
  useLayoutEffect(() => {
    committed.current = snapshot;
    return () => { committed.current = undefined; };
  }, [snapshot]);
  const read = useCallback(() => {
    if (!committed.current) throw new Error("No current page snapshot.");
    return boundedSnapshot(committed.current, () => { if (domain) recordActivity(domain, name, "truncated"); });
  }, [domain, name]);
  usePageTool({
    name, description, bindingKey: snapshot === undefined ? undefined : bindingKey,
    read, untrustedContentHint: true,
  });
}
