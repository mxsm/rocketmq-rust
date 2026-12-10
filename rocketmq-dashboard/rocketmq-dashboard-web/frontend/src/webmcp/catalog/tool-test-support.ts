import { afterEach, expect, vi } from 'vitest';
import type { DashboardToolScope, ToolDefinition } from '../define-tool';
import { ToolRegistry } from '../runtime';
import { FakeModelContext } from '../testing/fake-model-context';

afterEach(() => vi.unstubAllGlobals());

export async function toolHarness(
  definitions: ToolDefinition[], replies: Record<string, unknown> = {}, navigate: DashboardToolScope['navigate'] = vi.fn(),
  configuration: Pick<DashboardToolScope, 'currentProxyAddr'> = {}
) {
  const fetch = vi.fn(async (path: string, _request: RequestInit) => {
    if (!Object.prototype.hasOwnProperty.call(replies, path)) throw new Error('Unexpected test API path: ' + path);
    const reply = replies[path];
    return reply instanceof Response ? reply : Response.json({ success: true, code: 'OK', message: '', data: reply });
  });
  vi.stubGlobal('fetch', fetch);
  const context = new FakeModelContext();
  const registry = new ToolRegistry(context);
  const scope: DashboardToolScope = {
    user: { username: 'ops', role: 'admin' },
    environment: { id: 'local', name: 'Local', namesrv: 'localhost:9876', proxy: null, useTLS: false },
    webmcpMode: 'read',
    page: { name: 'dashboard', params: {}, query: {} },
    toolGroups: ['context'],
    navigate,
    ...configuration
  };
  await registry.replaceAll(definitions, () => scope);
  return {
    context, fetch, navigate,
    invoke: context.invoke.bind(context),
    expectRequests(tool: string, paths: string[]) {
      expect(fetch.mock.calls.map(([path, request]) => ({
        path, method: request.method ?? 'GET', credentials: request.credentials,
        tool: new Headers(request.headers).get('X-Dashboard-Agent-Tool')
      }))).toEqual(paths.map((path) => ({ path, method: 'GET', credentials: 'include', tool })));
    }
  };
}

export function notFound() {
  return Response.json({ success: false, code: 'NOT_FOUND', message: 'private backend detail' }, { status: 404 });
}

export const notFoundResult = {
  ok: false,
  error: {
    code: 'NOT_FOUND', retryable: false, hint: 'Check the resource name and active environment.'
  }
};
