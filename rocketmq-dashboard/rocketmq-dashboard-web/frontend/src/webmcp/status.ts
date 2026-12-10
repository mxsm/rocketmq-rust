import { createContext, useContext } from 'react';

export interface WebMcpStatus {
  status: 'unsupported' | 'disabled' | 'read' | 'write';
  toolNames: readonly string[];
  stopped: boolean;
  stop(): void;
  resume(): void;
}

export const unsupportedStatus: WebMcpStatus = {
  status: 'unsupported',
  toolNames: [],
  stopped: false,
  stop() {},
  resume() {}
};

export const WebMcpStatusContext = createContext(unsupportedStatus);

export function useWebMcpStatus() {
  return useContext(WebMcpStatusContext);
}
