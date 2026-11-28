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

export type PageToolSession = Pick<AuthSession, "tenantId" | "clusterIds" | "roles">;
const PageToolContext = createContext<{ key: string; session: PageToolSession; expiresAt?: number } | undefined>(undefined);

export function usePageToolSession() {
  return useContext(PageToolContext)?.session;
}

export function PageToolBoundary({ children }: PropsWithChildren) {
  const { status, session, mode } = useAuth();
  const scope = useWorkspaceScope();
  const { demoMode } = useSreData();
  const location = useLocation();
  const ready = status === "authenticated" && !!session?.subject && !!session.tenantId &&
    session.clusterIds.length > 0 && !scope.invalid && !!scope.scopeKey &&
    (!scope.clusterId || session.clusterIds.includes(scope.clusterId)) &&
    (session.expiresAt === undefined || session.expiresAt * 1000 > Date.now());
  const owner = ready ? {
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
  name, description, bindingKey, read, unavailableMessage, untrustedContentHint,
}: PageToolDefinition) {
  const owner = useContext(PageToolContext);
  const ownerKey = owner?.key;
  const expiresAt = owner?.expiresAt;
  useLayoutEffect(() => {
    if (!ownerKey || !bindingKey) return;
    const context = nativeModelContext();
    if (!context) return;
    const registration = new AbortController();
    void registerPageTool(context, {
      name, description, bindingKey, read, unavailableMessage, untrustedContentHint,
    }, registration.signal, expiresAt).catch(() => registration.abort());
    return () => registration.abort();
  }, [bindingKey, description, expiresAt, name, ownerKey, read, unavailableMessage, untrustedContentHint]);
}

/** Pass undefined until a successful snapshot belongs to the current page selection. */
export function usePageSnapshot(
  name: string, description: string, bindingKey: string | undefined, snapshot: object | undefined,
) {
  const committed = useRef<object | undefined>(undefined);
  useLayoutEffect(() => {
    committed.current = snapshot;
    return () => { committed.current = undefined; };
  }, [snapshot]);
  const read = useCallback(() => {
    if (!committed.current) throw new Error("No current page snapshot.");
    return boundedSnapshot(committed.current);
  }, []);
  usePageTool({
    name, description, bindingKey: snapshot === undefined ? undefined : bindingKey,
    read, untrustedContentHint: true,
  });
}
