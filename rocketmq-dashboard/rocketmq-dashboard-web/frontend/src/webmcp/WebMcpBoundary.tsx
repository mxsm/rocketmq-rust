import { useEffect, useMemo, useRef, useState, type ComponentType, type ReactNode } from 'react';
import { nativeModelContext } from './native';
import type { WebMcpProviderProps } from './WebMcpProvider';
import type { WebMcpShellBindings, WebMcpShellState } from './shell-state';
import { unsupportedStatus, WebMcpStatusContext, type WebMcpStatus } from './status';

interface Props {
  children(bindings?: WebMcpShellBindings): ReactNode;
}

export function WebMcpBoundary({ children }: Props) {
  const supported = useMemo(() => nativeModelContext() !== undefined, []);
  const currentShellState = useRef<WebMcpShellState>({ session: null, config: null });
  const [shellState, setShellState] = useState(currentShellState.current);
  const [status, publishStatus] = useState(unsupportedStatus);
  const [Provider, setProvider] = useState<ComponentType<WebMcpProviderProps>>();

  const bindings = useMemo<WebMcpShellBindings>(() => {
    const update = (patch: Partial<WebMcpShellState>) => {
      // A retained call can finish before React commits its next render.
      currentShellState.current = { ...currentShellState.current, ...patch };
      setShellState(currentShellState.current);
    };
    return {
      initialRequests: (initialRequests) => update({ initialRequests }),
      sessionChanged: (session) => update({ session }),
      configChanged: (config) => update({ config })
    };
  }, []);

  useEffect(() => {
    if (!supported) return;
    let active = true;
    void import('./WebMcpProvider').then(({ default: Provider }) => {
      if (active) setProvider(() => Provider);
    }).catch(() => {
      // The dashboard shell remains available if the browser integration fails to load.
    });
    return () => { active = false; };
  }, [supported]);

  return (
    <WebMcpStatusContext.Provider value={status}>
      {Provider && <Provider {...shellState} currentShellState={currentShellState} publishStatus={publishStatus} />}
      {children(supported ? bindings : undefined)}
    </WebMcpStatusContext.Provider>
  );
}
