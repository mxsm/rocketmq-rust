import { afterEach, describe, expect, it, vi } from 'vitest';
import { ApiClientError } from '../api/client';
import { clearActivity, getActivity } from './activity/activity-store';
import { defineTool, type DashboardToolScope } from './define-tool';
import { object, string } from './schema';

const scope: DashboardToolScope = {
  user: { username: 'operator', role: 'admin' },
  environment: { id: 'local', name: 'Local', namesrv: null, proxy: null, useTLS: false },
  webmcpMode: 'read',
  page: { name: 'dashboard', params: {}, query: {} },
  navigate: () => {},
  toolGroups: ['example']
};
const metadata = {
  name: 'test_tool',
  title: 'Test tool',
  description: 'Reads a sample.',
  annotations: { readOnlyHint: true },
  input: object({ topic: string({ maxLength: 50 }) }, ['topic']),
  argsSummary: ({ topic }: { topic: string }) => ({ topic })
};

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  clearActivity();
});

describe('WebMCP tool execution', () => {
  it('validates unknown fields and wrong types independently of browser validation', async () => {
    const run = vi.fn(() => ({ data: {} }));
    const tool = defineTool({ ...metadata, run }).bind(new AbortController().signal, () => scope);
    const options = { signal: new AbortController().signal };
    const error = { ok: false, error: { code: 'INVALID_ARGUMENT', retryable: false } };
    await expect(tool.execute({ topic: 7 }, options)).resolves.toMatchObject(error);
    await expect(tool.execute({ topic: 'demo', unknown: true }, options)).resolves.toMatchObject(error);
    expect(run).not.toHaveBeenCalled();
  });

  it.each([
    ['NOT_FOUND', 404, false, 'The requested resource was not found.'],
    ['INTERNAL_ERROR', 503, true, 'The dashboard request could not be completed.'],
    ['NETWORK_ERROR', undefined, true, 'Unable to reach the dashboard backend.']
  ])('projects a safe English error for %s', async (code, status, retryable, message) => {
    const tool = defineTool({
      ...metadata,
      run() {
        throw new ApiClientError(code, 'unsafe://details', { status, details: { password: 'redacted-by-projection' } });
      }
    }).bind(new AbortController().signal, () => scope);
    const result = await tool.execute({ topic: 'demo' }, { signal: new AbortController().signal });
    expect(result).toEqual({
      ok: false,
      error: {
        code, retryable, message,
        ...(code === 'NOT_FOUND' && { hint: 'Check the resource name and active environment.' })
      }
    });
  });

  it('throws AbortError on a session-expired response', async () => {
    const tool = defineTool({
      ...metadata,
      run() {
        throw new ApiClientError('AUTH_ERROR', 'Details must stay private.', { status: 401 });
      }
    }).bind(new AbortController().signal, () => scope);
    await expect(tool.execute({ topic: 'demo' }, { signal: new AbortController().signal })).rejects.toHaveProperty('name', 'AbortError');
  });

  it('times out promptly when a transport never returns', async () => {
    vi.useFakeTimers();
    let runSignal: AbortSignal | undefined;
    const tool = defineTool({
      ...metadata, timeoutMs: 20,
      run(_input, { signal }) {
        runSignal = signal;
        return new Promise(() => {});
      }
    }).bind(new AbortController().signal, () => scope);
    const pending = tool.execute({ topic: 'demo' }, { signal: new AbortController().signal });
    await vi.advanceTimersByTimeAsync(20);
    await expect(pending).resolves.toMatchObject({ ok: false, error: { code: 'TIMEOUT', retryable: true } });
    expect(runSignal?.aborted).toBe(true);
  });

  it.each(['caller', 'registration', 'fallback'])('interrupts work and discards late results on %s cancellation', async (source) => {
    if (source === 'fallback') vi.stubGlobal('AbortSignal', { any: undefined });
    let finish!: (result: { data: string }) => void;
    let runSignal: AbortSignal | undefined;
    const controller = new AbortController();
    const caller = new AbortController();
    const tool = defineTool({
      ...metadata,
      run(_input, { signal }) {
        runSignal = signal;
        return new Promise((resolve) => { finish = resolve; });
      }
    }).bind(controller.signal, () => scope);
    const pending = tool.execute({ topic: 'demo' }, { signal: caller.signal });
    (source === 'caller' ? caller : controller).abort();
    await expect(pending).rejects.toHaveProperty('name', 'AbortError');
    expect(runSignal?.aborted).toBe(true);
    finish({ data: 'old result' });
    expect(getActivity().map(({ outcome }) => outcome)).toEqual(['cancelled']);
  });

  it('rechecks scope after the async read even before the registry is cleared', async () => {
    let active = true;
    const tool = defineTool({
      ...metadata,
      async run() {
        active = false;
        return { data: 'old environment' };
      }
    }).bind(new AbortController().signal, () => active ? scope : undefined);
    await expect(tool.execute({ topic: 'demo' }, { signal: new AbortController().signal })).rejects.toHaveProperty('name', 'AbortError');
  });

  it('bounds successful output and only records explicit name fields', async () => {
    const tool = defineTool({
      ...metadata,
      run: () => ({ data: { items: Array(30).fill('one') } })
    }).bind(new AbortController().signal, () => scope);
    await expect(tool.execute({ topic: 'https://secrets.example' }, { signal: new AbortController().signal })).resolves.toEqual({
      ok: true,
      environment: scope.environment,
      data: { items: Array(25).fill('one') },
      hasMore: true,
      nextCursor: null
    });
    expect(getActivity()).toEqual([expect.objectContaining({ outcome: 'truncated' })]);
    expect(getActivity()[0]).not.toHaveProperty('argsSummary');
  });
});
