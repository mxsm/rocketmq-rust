import { ApiClientError, safeServerErrorMessage } from '../api/client';
import { currentActivitySession, recordActivity, startCall, type ToolOutcome } from './activity/activity-store';
import { agentApis } from './agent-client';
import type { ModelContextTool, ToolAnnotations } from './model-context';
import { bounded } from './output';
import type { Schema } from './schema';

export interface ToolEnvironment {
  id: string | null;
  name: string | null;
  namesrv: string | null;
  proxy: string | null;
  useTLS: boolean;
}

export interface DashboardPageContext {
  name: string | null;
  params: Readonly<Record<string, string>>;
  query: Readonly<Record<string, string>>;
}

export interface DashboardToolScope {
  user: { username: string | null; role: 'admin' | 'local_operator' };
  environment: ToolEnvironment;
  currentProxyAddr?: string | null;
  webmcpMode: 'read' | 'write';
  page: DashboardPageContext;
  toolGroups: readonly string[];
  navigate(path: `/${string}`): void;
}

interface ToolRunContext extends DashboardToolScope {
  signal: AbortSignal;
  apis: ReturnType<typeof agentApis>;
}

export interface ToolError {
  code: string;
  message: string;
  retryable: boolean;
  hint?: string;
}

type ToolRunResult = { data: unknown; hasMore?: boolean; nextCursor?: string | null } | { error: ToolError };

export interface ToolDefinition extends Omit<ModelContextTool, 'execute'> {
  group: string;
  bind(registration: AbortSignal, scope: () => DashboardToolScope | undefined): ModelContextTool;
}

interface ToolOptions<T> {
  name: string;
  title: string;
  group?: string;
  description: string;
  input: Schema<T>;
  annotations: ToolAnnotations;
  timeoutMs?: number;
  argsSummary?(input: T): Readonly<Record<string, string>>;
  run(input: T, context: ToolRunContext): ToolRunResult | Promise<ToolRunResult>;
}

function cancelled() {
  return new DOMException('The dashboard tool call was cancelled.', 'AbortError');
}

function combineSignals(signals: AbortSignal[]) {
  if (typeof AbortSignal.any === 'function') {
    return { signal: AbortSignal.any(signals), dispose: () => {} };
  }

  const combined = new AbortController();
  const abort = () => combined.abort();
  for (const signal of signals) {
    if (signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
  }
  return {
    signal: combined.signal,
    dispose: () => signals.forEach((signal) => signal.removeEventListener('abort', abort))
  };
}

const publicHints: Readonly<Record<string, string>> = {
  NOT_FOUND: 'Check the resource name and active environment.'
};

function safeApiError(error: ApiClientError): ToolError {
  const code = /^[A-Za-z][A-Za-z0-9_.]{0,95}$/.test(error.code) ? error.code : 'REQUEST_FAILED';
  const status = error.status ?? 0;
  const hint = Object.prototype.hasOwnProperty.call(publicHints, code) ? publicHints[code] : undefined;
  return {
    code,
    message: code === 'NETWORK_ERROR' ? 'Unable to reach the dashboard backend.' : safeServerErrorMessage(code, status),
    retryable: code === 'NETWORK_ERROR' || (status >= 500 && status < 600),
    ...(hint && { hint })
  };
}

export function defineTool<T>({
  name, title, group = 'context', description, input, annotations, timeoutMs = 20_000, argsSummary, run
}: ToolOptions<T>): ToolDefinition {
  const metadata = { name, title, description, inputSchema: input.jsonSchema, annotations };
  return {
    ...metadata,
    group,
    bind(registration, scope) {
      return {
        ...metadata,
        async execute(raw, { signal: caller }) {
          const started = performance.now();
          const activitySession = currentActivitySession();
          const deadline = new AbortController();
          const active = combineSignals([registration, caller, deadline.signal]);
          let timer: ReturnType<typeof setTimeout> | undefined;
          let onAbort: (() => void) | undefined;
          let call: ReturnType<typeof startCall>;
          let reported = false;
          const report = (outcome: ToolOutcome) => {
            if (!reported && activitySession === currentActivitySession()) {
              reported = true;
              recordActivity(name, outcome, performance.now() - started, undefined, call);
            }
          };
          const checkedResult = (outcome: ToolOutcome, result: object) => {
            if (!stillPermitted()) throw cancelled();
            report(outcome);
            if (!stillPermitted()) throw cancelled();
            return result;
          };
          const stillPermitted = () => !registration.aborted && !caller.aborted && scope() !== undefined;
          try {
            const current = scope();
            if (active.signal.aborted || !current) throw cancelled();
            if (!input.accepts(raw)) {
              call = startCall(name);
              return checkedResult('invalid_input', {
                ok: false,
                error: { code: 'INVALID_ARGUMENT', message: 'Tool arguments do not match the input schema.', retryable: false }
              });
            }

            call = startCall(name, argsSummary?.(raw));
            timer = setTimeout(() => deadline.abort(), timeoutMs);
            const result = await new Promise<ToolRunResult>((resolve, reject) => {
              onAbort = () => reject(cancelled());
              active.signal.addEventListener('abort', onAbort, { once: true });
              if (active.signal.aborted) onAbort();
              else Promise.resolve(run(raw, { ...current, signal: active.signal, apis: agentApis(name, active.signal) })).then(resolve, reject);
            });
            if (!stillPermitted()) throw cancelled();
            if ('error' in result) {
              return checkedResult(result.error.code === 'INVALID_ARGUMENT' ? 'invalid_input' : 'failed', {
                ok: false,
                error: result.error
              });
            }

            const envelope = { ok: true, environment: current.environment };
            const output = bounded(result.data, result, envelope);
            return checkedResult(output.hasMore ? 'truncated' : 'succeeded', { ...envelope, ...output });
          } catch (error) {
            if (!stillPermitted() || error instanceof ApiClientError && error.status === 401) {
              report('cancelled');
              throw cancelled();
            }

            if (deadline.signal.aborted) {
              return checkedResult('failed', {
                ok: false,
                error: { code: 'TIMEOUT', message: 'The dashboard tool timed out.', retryable: true }
              });
            }
            return checkedResult('failed', {
              ok: false,
              error: error instanceof ApiClientError
                ? safeApiError(error)
                : { code: 'REQUEST_FAILED', message: 'The dashboard tool could not complete the request.', retryable: false }
            });
          } finally {
            clearTimeout(timer);
            if (onAbort) active.signal.removeEventListener('abort', onAbort);
            active.dispose();
          }
        }
      };
    }
  };
}
