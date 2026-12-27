import { act, renderHook } from "@testing-library/react";

import type { WorkflowStreamEvent } from "@/api/types";
import { useWorkflowProgress } from "./useWorkflowProgress";
import { useAsyncResource } from "./useAsyncResource";

const A = "cluster-a";
const B = "cluster-b";
const state = vi.hoisted(() => ({
  api: { subscribeWorkflowEvents: vi.fn() },
  emit: undefined as ((event: WorkflowStreamEvent) => void) | undefined,
  end: undefined as (() => void) | undefined,
  signal: undefined as AbortSignal | undefined,
}));
vi.mock("@/data/SreDataContext", () => ({
  useSreData: () => ({ api: state.api }),
}));
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    session: { tenantId: "tenant" },
    hasClusterScope: (id: string) => [A, B].includes(id),
  }),
}));

function event(
  overrides: Partial<WorkflowStreamEvent> = {},
): WorkflowStreamEvent {
  return {
    tenant_id: "tenant",
    cluster_id: A,
    aggregate_type: "investigation",
    aggregate_id: "object",
    event_type: "diagnosis.ready",
    payload: {},
    correlation_id: "correlation",
    occurred_at: "2026-11-11T10:00:00Z",
    ...overrides,
  };
}
async function flush() {
  await act(async () => {
    await Promise.resolve();
    await Promise.resolve();
  });
}

describe("shared workflow progress", () => {
  beforeEach(() => {
    state.api = {
      subscribeWorkflowEvents: vi.fn(
        (emit: (event: WorkflowStreamEvent) => void, signal: AbortSignal) => {
          state.emit = emit;
          state.signal = signal;
          return new Promise<void>((resolve) => {
            state.end = resolve;
          });
        },
      ),
    };
  });
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it("uses one foreground timer, immediate wake-up and only the disconnect poll after a stream failure", async () => {
    vi.useFakeTimers();
    const hidden = vi.spyOn(document, "hidden", "get").mockReturnValue(false);
    const poll = vi.fn();
    const observer = renderHook(() => useWorkflowProgress(A, poll, { reconcile: true }));
    const advance = async (ms: number) => { await act(async () => { await vi.advanceTimersByTimeAsync(ms); }); };
    expect(vi.getTimerCount()).toBe(1);
    await advance(27_999);
    expect(poll).not.toHaveBeenCalled();
    await advance(1);
    expect(poll).toHaveBeenCalledTimes(1);
    hidden.mockReturnValue(true);
    document.dispatchEvent(new Event("visibilitychange"));
    expect(vi.getTimerCount()).toBe(0);
    await advance(60_000);
    expect(poll).toHaveBeenCalledTimes(1);
    hidden.mockReturnValue(false);
    document.dispatchEvent(new Event("visibilitychange"));
    await flush();
    expect(poll).toHaveBeenCalledTimes(2);
    window.dispatchEvent(new Event("focus"));
    await flush();
    expect(poll).toHaveBeenCalledTimes(3);
    act(() => state.end?.());
    await flush();
    expect(observer.result.current.transport).toBe("polling");
    expect(vi.getTimerCount()).toBe(1);
    expect(poll).toHaveBeenCalledTimes(4);
    await advance(29_999);
    expect(poll).toHaveBeenCalledTimes(6);
    await advance(1);
    expect(poll).toHaveBeenCalledTimes(7);
    observer.unmount();
    expect(vi.getTimerCount()).toBe(0);
    window.dispatchEvent(new Event("focus"));
    await flush();
    expect(poll).toHaveBeenCalledTimes(7);
  });

  it("coalesces timers, focus and stream bursts behind a single active read with one pending refresh", async () => {
    vi.useFakeTimers();
    vi.spyOn(document, "hidden", "get").mockReturnValue(false);
    const releases: Array<() => void> = [];
    let active = 0;
    let peak = 0;
    const read = vi.fn(async () => {
      peak = Math.max(peak, ++active);
      await new Promise<void>(resolve => releases.push(resolve));
      active--;
    });
    const observer = renderHook(() => useWorkflowProgress(A, read, { reconcile: true }));
    for (let n = 0; n < 100; n++) {
      act(() => state.emit?.(event({ event_id: "burst-" + n })));
    }
    await flush();
    window.dispatchEvent(new Event("focus"));
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(read).toHaveBeenCalledTimes(1);
    releases.shift()?.();
    await flush();
    expect(read).toHaveBeenCalledTimes(2);
    releases.shift()?.();
    await flush();
    expect(peak).toBe(1);
    expect(active).toBe(0);
    expect(read).toHaveBeenCalledTimes(2);
    observer.unmount();
  });

  it("shares a stream, filters identity/object scope, and cancels after the last consumer", async () => {
    const a = vi.fn();
    const b = vi.fn();
    const first = renderHook(() =>
      useWorkflowProgress(A, a, {
        aggregateType: "investigation",
        aggregateId: "object",
      }),
    );
    const second = renderHook(() => useWorkflowProgress(B, b));
    expect(state.api.subscribeWorkflowEvents).toHaveBeenCalledTimes(1);
    act(() => {
      state.emit?.(event({ tenant_id: "foreign" }));
      state.emit?.(event({ aggregate_id: "other-object" }));
      state.emit?.(event());
      state.emit?.(event());
      state.emit?.(event({ cluster_id: B }));
    });
    await flush();
    expect(a).toHaveBeenCalledTimes(1);
    expect(b).toHaveBeenCalledTimes(1);
    expect(first.result.current.events).toHaveLength(1);
    first.unmount();
    expect(state.signal?.aborted).toBe(false);
    second.unmount();
    expect(state.signal?.aborted).toBe(true);
  });

  it("serializes slow polling and discards queued refreshes after unmount", async () => {
    vi.useFakeTimers();
    let finish!: () => void;
    const poll = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        }),
    );
    const resource = renderHook(() => useWorkflowProgress(A, poll));
    act(() => state.end?.());
    await flush();
    expect(poll).toHaveBeenCalledTimes(1);
    await act(async () => {
      vi.advanceTimersByTime(30_000);
    });
    expect(poll).toHaveBeenCalledTimes(1);
    await act(async () => finish());
    await flush();
    expect(poll).toHaveBeenCalledTimes(2);
    await act(async () => {
      vi.advanceTimersByTime(20_000);
    });
    resource.unmount();
    await act(async () => finish());
    await flush();
    expect(poll).toHaveBeenCalledTimes(2);
    expect(state.signal?.aborted).toBe(true);
  });

  it("waits for the real resource load while coalescing a stream burst", async () => {
    const requests: Array<{ signal: AbortSignal; finish: (value: string) => void }> = [];
    const load = vi.fn((signal: AbortSignal) => {
      if (!requests.length) {
        requests.push({ signal, finish: () => undefined });
        return Promise.resolve("saved snapshot");
      }
      return new Promise<string>((finish) => requests.push({ signal, finish }));
    });
    const resource = renderHook(() => {
      const data = useAsyncResource(load);
      useWorkflowProgress(A, data.reload);
      return data;
    });
    await flush();
    expect(resource.result.current.data).toBe("saved snapshot");
    for (let index = 0; index < 6; index += 1) {
      act(() => state.emit?.(event({ event_id: `event-${index}` })));
      await flush();
    }
    expect(load).toHaveBeenCalledTimes(2);
    expect(requests[1].signal.aborted).toBe(false);
    expect(resource.result.current.data).toBe("saved snapshot");
    await act(async () => requests[1].finish("updated snapshot"));
    await flush();
    expect(load).toHaveBeenCalledTimes(3);
    expect(resource.result.current.data).toBe("updated snapshot");
    act(() => state.emit?.(event({ event_id: "last-event" })));
    await flush();
    resource.unmount();
    await act(async () => requests[2].finish("late snapshot"));
    await flush();
    expect(load).toHaveBeenCalledTimes(3);
    expect(state.signal?.aborted).toBe(true);
  });
});
