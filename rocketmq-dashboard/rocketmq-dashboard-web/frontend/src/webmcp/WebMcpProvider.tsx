import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type RefObject } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { clearActivity } from './activity/activity-store';
import type { DashboardToolScope } from './define-tool';
import { nativeModelContext, ToolRegistry, waitForToolsUntil } from './runtime';
import { dashboardPageContext, safeEnvironment, safeName } from './page-context';
import type { WebMcpShellState } from './shell-state';
import type { WebMcpStatus } from './status';

export { useWebMcpStatus } from './status';

const loadCatalog = () => import('./catalog');

export interface WebMcpProviderProps extends WebMcpShellState {
  currentShellState: RefObject<WebMcpShellState>;
  publishStatus(status: WebMcpStatus): void;
}

export default function WebMcpProvider({
  config, session, initialRequests, currentShellState, publishStatus
}: WebMcpProviderProps) {
  const native = useMemo(() => import.meta.env.VITE_WEBMCP !== 'off' ? nativeModelContext() : undefined, []);
  const registry = useMemo(() => native && new ToolRegistry(native), [native]);
  const location = useLocation();
  const navigate = useNavigate();
  const route = useRef({ location, navigate });
  const scopeGeneration = useRef(0);
  const readySignalled = useRef(false);
  const [stopped, setStopped] = useState(false);
  const [expired, setExpired] = useState(false);
  const [toolNames, setToolNames] = useState<readonly string[]>([]);
  const sessionId = session?.authenticated ? JSON.stringify([session.loginRequired, session.username, session.loginTime]) : null;
  const mode = config?.webmcpMode;
  const status: WebMcpStatus['status'] = !registry ? 'unsupported'
    : stopped || expired || !session?.authenticated || session.authReason ? 'disabled'
      : mode === 'read' || mode === 'write' ? mode : 'disabled';

  useLayoutEffect(() => {
    route.current = { location, navigate };
  }, [location, navigate]);

  const clear = useCallback(() => {
    scopeGeneration.current += 1;
    registry?.clear();
    setToolNames((current) => current.length ? [] : current);
  }, [registry]);

  const stop = useCallback(() => {
    clear();
    clearActivity();
    setStopped(true);
  }, [clear]);

  const resume = useCallback(() => setStopped(false), []);

  useLayoutEffect(() => {
    if (!registry) return;
    const onExpired = () => {
      clear();
      clearActivity();
      setExpired(true);
    };
    window.addEventListener('rocketmq-auth-expired', onExpired);
    window.addEventListener('rocketmq-config-updated', clear);
    return () => {
      window.removeEventListener('rocketmq-auth-expired', onExpired);
      window.removeEventListener('rocketmq-config-updated', clear);
      clearActivity();
    };
  }, [clear, registry]);

  useLayoutEffect(() => {
    clearActivity();
  }, [sessionId]);

  useEffect(() => {
    if (!native || !initialRequests || readySignalled.current) return;
    readySignalled.current = true;
    waitForToolsUntil(native, initialRequests);
  }, [native, initialRequests]);

  useLayoutEffect(() => {
    if (!registry || (status !== 'read' && status !== 'write') || !config || !session) return;
    let active = true;
    const generation = scopeGeneration.current;
    const isActive = () => active && generation === scopeGeneration.current && currentShellState.current?.config === config &&
      currentShellState.current?.session === session;
    const environment = safeEnvironment(config);
    // This display label mirrors the backend's authenticated audit actor kinds.
    const user = {
      username: safeName(session.username),
      role: session.loginRequired ? 'admin' as const : 'local_operator' as const
    };
    void loadCatalog().then(async ({ readTools }) => {
      if (!isActive()) return;
      const tools = readTools.filter(({ annotations }) => !annotations?.consequentialHint);
      const groups = [...new Set(tools.map(({ group }) => group))];
      const scope = (): DashboardToolScope | undefined => isActive() ? {
        user,
        environment,
        currentProxyAddr: config.currentProxyAddr,
        webmcpMode: status,
        page: dashboardPageContext(route.current.location),
        toolGroups: groups,
        navigate: (path) => route.current.navigate(path)
      } : undefined;
      const names = await registry.replaceAll(tools, scope);
      if (isActive()) setToolNames(names);
    }).catch(() => {
      if (isActive()) clear();
    });

    return () => {
      active = false;
      clear();
    };
  }, [clear, config, currentShellState, registry, session, status]);

  useLayoutEffect(() => {
    publishStatus({ status, toolNames, stopped, stop, resume });
  }, [publishStatus, resume, status, stop, stopped, toolNames]);

  return null;
}
