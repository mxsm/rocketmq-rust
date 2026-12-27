import { act, render, screen } from "@testing-library/react";
import { StrictMode } from "react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiError } from "@/api/client";
import type { NativePageTool } from "./native";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";
import { usePageSnapshot, usePageTool } from "./usePageTool";

const state = vi.hoisted(() => ({
  status: "authenticated",
  session: { subject: "reader", tenantId: "tenant", clusterIds: ["east", "west"], roles: ["read"], expiresAt: undefined as number | undefined },
  scope: { scopeKey: "east-24h", clusterId: "east", invalid: false },
  demoMode: false,
}));
vi.mock("@/auth/AuthContext", () => ({ useAuth: () => ({ status: state.status, session: state.session, mode: "oidc" }) }));
vi.mock("@/context/WorkspaceScopeContext", () => ({ useWorkspaceScope: () => state.scope }));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ demoMode: state.demoMode }) }));

type Read = (signal: AbortSignal) => Promise<object>;
const register = vi.fn<(tool: NativePageTool, opts: { signal: AbortSignal }) => Promise<void>>();
function probe(read: Read, selection = "open", withBoundary = true) {
  const page = <Reader selection={selection} read={read} />;
  return <StrictMode><MemoryRouter>{withBoundary ? <PageToolBoundary>{page}</PageToolBoundary> : page}</MemoryRouter></StrictMode>;
}
function Reader({ read, selection }: { read: Read; selection: string }) {
  usePageTool({ name: "test_read", description: "Read the selected records.", bindingKey: selection, read });
  return <button>Manual read</button>;
}
function Snapshot({ value }: { value?: object }) {
  usePageSnapshot("test_snapshot", "Read visible records.", "today", value);
  return null;
}
function current() {
  const active = register.mock.calls.filter(([, { signal }]) => !signal.aborted);
  expect(active).toHaveLength(1);
  return active[0][0];
}
function call(tool: NativePageTool, input: unknown = {}, signal = new AbortController().signal) {
  return tool.execute(input, { signal });
}
beforeEach(() => {
  state.status = "authenticated";
  state.session = { subject: "reader", tenantId: "tenant", clusterIds: ["east", "west"], roles: ["read"], expiresAt: undefined };
  state.scope = { scopeKey: "east-24h", clusterId: "east", invalid: false };
  state.demoMode = false;
  register.mockReset().mockResolvedValue(undefined);
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool: register } });
});
afterEach(() => {
  Reflect.deleteProperty(document, "modelContext");
  vi.unstubAllGlobals();
});

describe("native page tool lifecycle", () => {
  it("preserves manual use when unsupported, insecure, or registration is refused", async () => {
    const read = vi.fn<Read>();
    vi.stubGlobal("isSecureContext", false);
    const view = render(probe(read));
    expect(screen.getByRole("button")).toBeVisible();
    expect(register).not.toHaveBeenCalled();
    vi.stubGlobal("isSecureContext", true);
    Reflect.deleteProperty(document, "modelContext");
    view.rerender(probe(read, "changed"));
    expect(register).not.toHaveBeenCalled();
    register.mockRejectedValue(new Error("Browser denied registration"));
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool: register } });
    await act(async () => view.rerender(probe(read, "latest")));
    expect(register.mock.calls.at(-1)?.[1].signal.aborted).toBe(true);
    expect(screen.getByRole("button")).toBeVisible();
    expect(read).not.toHaveBeenCalled();
  });

  it("does not register without an authenticated owner or in a denied cluster", () => {
    const read = vi.fn<Read>();
    const view = render(probe(read, "open", false));
    state.status = "anonymous";
    view.rerender(probe(read));
    state.status = "authenticated";
    state.session.clusterIds = ["west"];
    view.rerender(probe(read));
    expect(register).not.toHaveBeenCalled();
    state.scope.clusterId = "west";
    view.rerender(probe(read));
    current();
    state.scope.invalid = true;
    view.rerender(probe(read));
    expect(register.mock.calls.every(([, { signal }]) => signal.aborted)).toBe(true);
  });

  it("rejects extra input before reading, isolates parallel calls, and redacts errors", async () => {
    const read = vi.fn<Read>()
      .mockImplementationOnce(() => new Promise(() => {}))
      .mockResolvedValueOnce({ count: 4 })
      .mockRejectedValueOnce(new Error("private upstream details"));
    render(probe(read));
    const tool = current();
    for (const input of [null, [], 42, { tenant: "foreign" }, { version: "v2" }, new Date()]) {
      await expect(call(tool, input)).rejects.toThrow("empty object");
    }
    expect(read).not.toHaveBeenCalled();
    const controller = new AbortController();
    const cancelled = expect(call(tool, {}, controller.signal)).rejects.toMatchObject({ name: "AbortError" });
    const second = call(tool);
    controller.abort();
    await cancelled;
    expect(read.mock.calls[0][0].aborted).toBe(true);
    await expect(second).resolves.toEqual({ count: 4 });
    await expect(call(tool)).rejects.toThrow(/^The scoped page summary is unavailable\.$/);
  });

  it("revokes old and pending handles on identity, scope, filter, mode, and unmount changes", async () => {
    let finish!: (value: object) => void;
    const read = vi.fn<Read>(() => new Promise((resolve) => { finish = resolve; }));
    const view = render(probe(read));
    const old = current();
    const lost = expect(call(old)).rejects.toMatchObject({ name: "AbortError" });
    state.session.subject = "another-reader";
    view.rerender(probe(read));
    await lost;
    finish({ private: "previous owner" });
    for (const change of [
      () => { state.session.roles = ["operator"]; },
      () => { state.scope.scopeKey = "west-7d"; },
      () => { state.demoMode = true; },
    ]) {
      const previous = current();
      change();
      view.rerender(probe(read));
      expect(current()).not.toBe(previous);
      await expect(call(previous)).rejects.toMatchObject({ name: "AbortError" });
    }
    register.mockImplementation(() => new Promise(() => {}));
    view.rerender(probe(read, "new filter"));
    const pendingRegistration = register.mock.calls.at(-1)![1].signal;
    view.unmount();
    expect(pendingRegistration.aborted).toBe(true);
    await expect(call(old)).rejects.toMatchObject({ name: "AbortError" });
    expect(read).toHaveBeenCalledTimes(1);
  });

  it("invalidates a read when the token expires before it settles", async () => {
    let finish!: (value: object) => void;
    const read: Read = () => new Promise((resolve) => { finish = resolve; });
    const expiry = Math.ceil(Date.now() / 1000) + 60;
    state.session.expiresAt = expiry;
    render(probe(read));
    const result = call(current());
    const activity = vi.fn();
    window.addEventListener("rocketmq-sre:webmcp-activity", activity);
    const clock = vi.spyOn(Date, "now").mockReturnValue(expiry * 1000);
    try {
      finish({ count: 2 });
      await expect(result).rejects.toThrow("expired");
      expect(activity.mock.calls.at(-1)?.[0].detail.outcome).toBe("denied");
    } finally {
      window.removeEventListener("rocketmq-sre:webmcp-activity", activity);
      clock.mockRestore();
    }
  });

  it("reports controlled access and scope denials separately from outages without exposing upstream details", async () => {
    const sensitive = "private authorization or service response";
    const read = vi.fn<Read>()
      .mockRejectedValueOnce(new ApiError(401, "authentication_required", sensitive))
      .mockRejectedValueOnce(new ApiError(403, "forbidden", sensitive))
      .mockRejectedValueOnce(new ApiError(409, "scope_mismatch", sensitive))
      .mockRejectedValueOnce(new ApiError(503, "source_unavailable", sensitive));
    render(probe(read));
    const activity = vi.fn();
    window.addEventListener("rocketmq-sre:webmcp-activity", activity);
    try {
      for (const outcome of ["denied", "denied", "denied", "unavailable"]) {
        await expect(call(current())).rejects.toThrow(outcome === "denied" ? /page scope is denied/ : /unavailable/);
        const detail = activity.mock.calls.at(-1)?.[0].detail;
        expect(detail.outcome).toBe(outcome);
        expect(JSON.stringify(detail)).not.toContain(sensitive);
      }
    } finally {
      window.removeEventListener("rocketmq-sre:webmcp-activity", activity);
    }
  });

  it("reads only committed ready snapshots and truncates complete rows to the byte and count limits", async () => {
    const page = (value?: object) => <MemoryRouter><PageToolBoundary><Snapshot value={value} /></PageToolBoundary></MemoryRouter>;
    const view = render(page());
    expect(register).not.toHaveBeenCalled();
    view.rerender(page({ items: Array.from({ length: 26 }, (_, id) => ({ id })), partial: true }));
    const tool = current();
    const clipped = await call(tool);
    expect(clipped).toMatchObject({ items: Array.from({ length: 25 }, (_, id) => ({ id })), has_more: true, partial: true });
    const large = { items: Array.from({ length: 12 }, (_, id) => ({ id, value: "大".repeat(1100) })), partial: false };
    view.rerender(page(large));
    expect(current()).toBe(tool);
    const short = await call(tool) as { items: unknown[]; has_more: boolean; partial: boolean };
    expect(short.items).toEqual(large.items.slice(0, short.items.length));
    expect(short.items.length).toBeGreaterThan(0);
    expect(short.items.length).toBeLessThan(large.items.length);
    expect(short).toMatchObject({ has_more: true, partial: false });
    expect(new TextEncoder().encode(JSON.stringify(short)).byteLength).toBeLessThanOrEqual(16 * 1024);
    view.rerender(page({ label: "x".repeat(17000) }));
    await expect(call(tool)).rejects.toThrow("unavailable");
    view.rerender(page());
    await expect(call(tool)).rejects.toMatchObject({ name: "AbortError" });
  });
});
