import { StrictMode } from 'react';
import { act, render, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { DashboardConfigView } from '../types/config';
import WebMcpProvider, { type WebMcpProviderProps } from './WebMcpProvider';
import type { ModelContextTool } from './model-context';
import type { WebMcpStatus } from './status';
import { FakeModelContext } from './testing/fake-model-context';

const catalogImported = vi.hoisted(() => vi.fn());
vi.mock('./catalog', async (importOriginal) => {
  catalogImported();
  return importOriginal();
});

const config: DashboardConfigView = {
  environmentId: 'local',
  environmentName: 'Local',
  revision: 1,
  endpoints: [],
  currentNamesrv: 'localhost:9876',
  currentProxyAddr: 'https://user:secret@proxy.example',
  namesrvAddrList: ['localhost:9876'],
  proxyAddrList: [],
  storageBackend: 'file',
  storageMode: 'singleNode',
  useTLS: true,
  useVIPChannel: false,
  webmcpMode: 'read'
};
const session = { loginRequired: true, authenticated: true, username: 'ops', loginTime: 1 };
const toolName = 'get_dashboard_context';

function setup(overrides: Partial<WebMcpProviderProps> = {}, path = '/dashboard') {
  const publishStatus = vi.fn<(next: WebMcpStatus) => void>();
  let state = { config, session } as Pick<WebMcpProviderProps, 'config' | 'session' | 'initialRequests'>;
  const currentShellState = { current: { ...state, ...overrides } };
  function renderProvider() {
    return (
      <StrictMode>
        <MemoryRouter initialEntries={[path]}>
          <WebMcpProvider {...state} currentShellState={currentShellState} publishStatus={publishStatus} />
        </MemoryRouter>
      </StrictMode>
    );
  }
  state = currentShellState.current;
  const view = render(renderProvider());
  return {
    status: () => publishStatus.mock.lastCall?.[0],
    changeBeforeCommit(patch: Partial<typeof state>) {
      currentShellState.current = { ...state, ...patch };
    },
    update(patch: Partial<typeof state>) {
      state = { ...state, ...patch };
      currentShellState.current = state;
      view.rerender(renderProvider());
    },
    unmount: view.unmount
  };
}

beforeEach(() => {
  vi.stubGlobal('isSecureContext', true);
});

afterEach(() => {
  Reflect.deleteProperty(document, 'modelContext');
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

function native() {
  const context = new FakeModelContext();
  Object.defineProperty(document, 'modelContext', { value: context, configurable: true });
  return context;
}

describe('Dashboard WebMCP provider', () => {
  it('does not load the catalog without native support', async () => {
    const app = setup();
    await act(async () => {});
    expect(app.status()).toMatchObject({ status: 'unsupported', toolNames: [] });
    expect(catalogImported).not.toHaveBeenCalled();
  });

  it('does not load or register the catalog if the build switch is off', async () => {
    vi.stubEnv('VITE_WEBMCP', 'off');
    const context = native();
    const app = setup();
    await act(async () => {});
    expect(app.status()).toMatchObject({ status: 'unsupported', toolNames: [] });
    expect(await context.getTools()).toEqual([]);
    expect(catalogImported).not.toHaveBeenCalled();
  });

  it('stays disabled without an authenticated session or an enabled server mode', async () => {
    const context = native();
    const app = setup({ session: null });
    expect(app.status()).toMatchObject({ status: 'disabled', toolNames: [] });
    app.update({ session: { ...session, authenticated: false } });
    expect(app.status()?.status).toBe('disabled');
    app.update({ session, config: { ...config, webmcpMode: 'off' } });
    expect(app.status()?.status).toBe('disabled');
    expect(await context.getTools()).toEqual([]);
  });

  it.each(['read', 'write'] as const)('registers the context once in %s mode under StrictMode', async (mode) => {
    const context = native();
    const register = vi.spyOn(context, 'registerTool');
    const app = setup({ config: { ...config, webmcpMode: mode } },
      '/consumers/example?tab=progress&url=https://test.invalid&secret=private');
    await waitFor(() => expect(app.status()).toMatchObject({ status: mode, toolNames: expect.arrayContaining([toolName]) }));
    expect((await context.getTools()).map(({ name }) => name)).toContain(toolName);
    expect(register.mock.calls.filter(([tool]) => tool.name === toolName)).toHaveLength(1);
    expect(await context.invoke(toolName, {})).toEqual({
      ok: true,
      environment: { id: 'local', name: 'Local', namesrv: 'localhost:9876', proxy: null, useTLS: true },
      data: {
        user: { username: 'ops', role: 'admin' },
        environment: { id: 'local', name: 'Local', namesrv: 'localhost:9876', proxy: null, useTLS: true },
        webmcpMode: mode,
        page: { name: 'consumer_detail', params: { group: 'example' }, query: { tab: 'progress' } },
        toolGroups: expect.arrayContaining(['context'])
      },
      hasMore: false,
      nextCursor: null
    });
    app.unmount();
    expect(await context.getTools()).toEqual([]);
  });

  it('passes the existing first-load promise to a native readiness hook', async () => {
    const context = native();
    const waitForToolsUntil = vi.fn();
    Object.assign(context, { waitForToolsUntil });
    const initialRequests = Promise.resolve();
    setup({ initialRequests });
    await act(async () => {});
    expect(waitForToolsUntil).toHaveBeenCalledExactlyOnceWith(initialRequests);
  });

  it('invalidates retained executions across environment, mode, stop, and expiration changes', async () => {
    const context = native();
    const register = vi.spyOn(context, 'registerTool');
    const app = setup();
    const current = () => register.mock.calls.filter(([tool]) => tool.name === toolName).slice(-1)[0]?.[0] as ModelContextTool;
    const execute = (tool: ModelContextTool) => tool.execute({}, { signal: new AbortController().signal });
    await waitFor(() => expect(app.status()?.toolNames).toContain(toolName));
    const oldEnvironment = current();
    app.update({ config: { ...config, environmentId: 'other' } });
    await expect(execute(oldEnvironment)).rejects.toHaveProperty('name', 'AbortError');
    await waitFor(() => expect(app.status()?.toolNames).toContain(toolName));
    const oldMode = current();
    app.update({ config: { ...config, environmentId: 'other', webmcpMode: 'write' } });
    await expect(execute(oldMode)).rejects.toHaveProperty('name', 'AbortError');
    await waitFor(() => expect(app.status()).toMatchObject({ status: 'write', toolNames: expect.arrayContaining([toolName]) }));
    const stopped = current();
    act(() => app.status()?.stop());
    await expect(execute(stopped)).rejects.toHaveProperty('name', 'AbortError');
    expect(await context.getTools()).toEqual([]);
    act(() => app.status()?.resume());
    await waitFor(() => expect(app.status()?.toolNames).toContain(toolName));
    const expired = current();
    act(() => window.dispatchEvent(new Event('rocketmq-auth-expired')));
    await expect(execute(expired)).rejects.toHaveProperty('name', 'AbortError');
    expect(await context.getTools()).toEqual([]);
    expect(app.status()?.status).toBe('disabled');
  });

  it.each([{ config: null }, { session: null }])('discards an in-flight result when shell state changes before commit (%j)', async (patch) => {
    const context = native();
    const app = setup();
    await waitFor(() => expect(app.status()?.toolNames).toContain(toolName));
    const pending = context.invoke(toolName, {});
    app.changeBeforeCommit(patch);
    await expect(pending).rejects.toHaveProperty('name', 'AbortError');
  });

  it('excludes malformed route names and unknown query values', async () => {
    const context = native();
    setup({}, '/consumers/https%3A%2F%2Fuser%3Apass%40test.invalid?tab=postgres%3A%2F%2Ftest&token=private');
    await waitFor(async () => expect((await context.getTools()).map(({ name }) => name)).toContain(toolName));
    expect(await context.invoke(toolName, {})).toMatchObject({
      data: { page: { name: 'consumer_detail', params: {}, query: {} } }
    });
  });
});
