import { afterEach, describe, expect, it, vi } from 'vitest';
import { clearActivity, getActivity } from './activity/activity-store';
import { dashboardContext } from './catalog/context';
import type { DashboardToolScope } from './define-tool';
import { nativeModelContext, ToolRegistry, waitForToolsUntil } from './runtime';
import { FakeModelContext } from './testing/fake-model-context';

const scope = (): DashboardToolScope => ({
  user: { username: 'operator', role: 'admin' },
  environment: { id: 'local', name: 'Local', namesrv: null, proxy: null, useTLS: false },
  webmcpMode: 'read',
  page: { name: 'dashboard', params: {}, query: {} },
  navigate: () => {},
  toolGroups: ['context']
});

afterEach(() => {
  vi.unstubAllGlobals();
  clearActivity();
});

describe('native WebMCP registration', () => {
  it('requires a secure context with a registration method', () => {
    vi.stubGlobal('document', { modelContext: new FakeModelContext() });
    vi.stubGlobal('isSecureContext', false);
    expect(nativeModelContext()).toBeUndefined();

    vi.stubGlobal('isSecureContext', true);
    expect(nativeModelContext()).toBe(document.modelContext);
    vi.stubGlobal('document', { modelContext: {} });
    expect(nativeModelContext()).toBeUndefined();
  });

  it('signals readiness only to implementations that support it', async () => {
    const ctx = new FakeModelContext();
    const ready = Promise.resolve();
    expect(() => waitForToolsUntil(ctx, ready)).not.toThrow();
    const wait = vi.fn();
    waitForToolsUntil(Object.assign(ctx, { waitForToolsUntil: wait }), ready);
    expect(wait).toHaveBeenCalledWith(ready);
  });

  it('can replace the same tool repeatedly and clear it', async () => {
    const context = new FakeModelContext();
    const registry = new ToolRegistry(context);
    const name = dashboardContext.name;
    expect(await registry.replaceAll([dashboardContext], scope)).toEqual([name]);
    expect(await registry.replaceAll([dashboardContext], scope)).toEqual([name]);
    expect((await context.getTools()).map((tool) => tool.name)).toEqual([name]);
    registry.clear();
    expect(await context.getTools()).toEqual([]);
    await expect(context.invoke(name, {})).rejects.toHaveProperty('name', 'InvalidStateError');
  });

  it('rolls back the whole set when any registration fails', async () => {
    const context = new FakeModelContext();
    const registry = new ToolRegistry(context);
    expect(await registry.replaceAll([dashboardContext, dashboardContext], scope)).toEqual([]);
    expect(await context.getTools()).toEqual([]);
    expect(getActivity().every(({ outcome }) => outcome === 'registration_failed')).toBe(true);
    expect(getActivity()).toHaveLength(2);
  });

  it('does not let a stale replacement abort the current set', async () => {
    const ctx = new FakeModelContext();
    const registry = new ToolRegistry(ctx);
    const stale = registry.replaceAll([dashboardContext, dashboardContext], scope);
    const latest = registry.replaceAll([dashboardContext], scope);
    await expect(stale).resolves.toEqual([]);
    await expect(latest).resolves.toEqual([dashboardContext.name]);
    await expect(ctx.invoke(dashboardContext.name, {})).resolves.toMatchObject({ ok: true });
  });

  it('preserves the newest registry when an abort listener calls back into replaceAll', async () => {
    const ctx = new FakeModelContext();
    const registry = new ToolRegistry(ctx);
    const nativeRegister = ctx.registerTool.bind(ctx);
    let reentered: Promise<string[]> | undefined;
    vi.spyOn(ctx, 'registerTool').mockImplementationOnce((tool, options) => {
      const first = nativeRegister(tool, options);
      options.signal.addEventListener('abort', () => {
        reentered = registry.replaceAll([dashboardContext], scope);
      }, { once: true });
      return first;
    });
    await registry.replaceAll([dashboardContext], scope);
    await expect(registry.replaceAll([dashboardContext], scope)).resolves.toEqual([]);
    await expect(reentered).resolves.toEqual([dashboardContext.name]);
    expect(await ctx.getTools()).toHaveLength(1);
  });

  it('blocks calls to partially registered tools', async () => {
    const ctx = new FakeModelContext();
    const registry = new ToolRegistry(ctx);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const nativeRegister = ctx.registerTool.bind(ctx);
    vi.spyOn(ctx, 'registerTool').mockImplementationOnce(async (tool, options) => {
      await nativeRegister(tool, options);
      await gate;
    });
    const replacement = registry.replaceAll([dashboardContext], scope);
    await expect(ctx.invoke(dashboardContext.name, {})).rejects.toHaveProperty('name', 'AbortError');
    release();
    await replacement;
    await expect(ctx.invoke(dashboardContext.name, {})).resolves.toMatchObject({ ok: true });
  });
});
