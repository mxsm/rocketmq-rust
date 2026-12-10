import type { DashboardConfigView } from '../types/config';
import type { SessionView } from '../types/auth';

export interface WebMcpShellBindings {
  initialRequests(ready: Promise<unknown>): void;
  sessionChanged(session: SessionView | null): void;
  configChanged(config: DashboardConfigView | null): void;
}

export interface WebMcpShellState {
  initialRequests?: Promise<unknown>;
  session: SessionView | null;
  config: DashboardConfigView | null;
}
