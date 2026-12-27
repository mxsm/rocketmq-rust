import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";

import { ApiError, type SreApi } from "@/api/client";
import type { DutyQueuePage, DutyQueueQuery, DutyQueueRow } from "@/api/types";
import { DEMO_CLUSTER_ID as cluster, DEMO_TENANT_ID as tenant } from "@/data/phase1Demo";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { PilotPageToolBoundary } from "@/test/PilotPageToolBoundary";
import type { NativePageTool } from "@/webmcp/native";

import { DutyWorkspace } from "./DutyWorkspace";

const start = Date.parse("2026-12-27T09:00:00.000Z");
const read = vi.fn<NonNullable<SreApi["listDutyQueue"]>>();
const stream = vi.fn<SreApi["subscribeWorkflowEvents"]>();
const api = { listDutyQueue: read, subscribeWorkflowEvents: stream };
const tools: { definition: NativePageTool; signal: AbortSignal }[] = [];
const visits = new Map();
let identity = tenant;
const time = (ms: number) => new Date(ms).toISOString();
const id = (n: number) => "50000000-0000-4000-8000-" + String(n).padStart(12, "0");
const token = (n: number) => "dq1." + id(1000 + n);

vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    status: identity ? "authenticated" : "anonymous",
    session: identity ? { subject: "operator", tenantId: identity, clusterIds: [cluster], roles: ["operator"] } : undefined,
    hasClusterScope: (id: string) => !!identity && id === cluster,
  }),
}));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ api, clusters: [], demoMode: false }) }));
vi.mock("@/context/WorkspaceScopeContext", () => ({
  useWorkspaceScope: () => ({
    scopeKey: identity, clusterId: cluster, invalid: false, dutyVisits: visits,
    window: { start: time(start - 86_400_000), end: time(start) },
  }),
}));

function item(n: number): DutyQueueRow {
  return {
    id: id(n), kind: "incident", group: "critical_unacked", carry_over: false, severity: "critical",
    title: "Item " + n, resource: "topic/orders", owner: "reader", status: "new",
    updated_at: time(start), due_at: null,
    diagnosis_summary: {
      revision_count: 1, latest_diagnosis_partial: n === 1, observed_at: time(start),
      valid_until: time(start + 300_000), source_gaps: [],
    },
  };
}
function page(query: DutyQueueQuery, overrides: Partial<DutyQueuePage> = {}): DutyQueuePage {
  const observed = query.cursor ? start : Date.now();
  return {
    schema_version: "rocketmq-sre.duty-queue.v1", cluster_id: cluster, view: query.view,
    mode: query.mode, history: query.history, observed_at: time(observed), expires_at: time(observed + 120_000),
    window_start: query.from ?? time(observed - 86_400_000), window_end: query.to ?? time(observed),
    items: [item(query.cursor === token(2) ? 2 : 1)], counts: [],
    next_cursor: query.cursor === token(2) ? null : token(2), first_cursor: token(1), incidents_cursor: token(1),
    partial: false, warnings: [], ...overrides,
  };
}

const active = () => tools.find(t => !t.signal.aborted)?.definition;
const invoke = (tool = active()!) => tool.execute({}, { signal: new AbortController().signal });

function tree(path = "/incidents") {
  return (
    <MemoryRouter initialEntries={[path]}>
      <OperatorPreferencesProvider>
        <PilotPageToolBoundary>
          <DutyWorkspace home={path === "/"} legacy={<span>Legacy fallback</span>} />
        </PilotPageToolBoundary>
      </OperatorPreferencesProvider>
    </MemoryRouter>
  );
}

async function tick(ms = 0) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(start);
  vi.spyOn(document, "hidden", "get").mockReturnValue(false);
  identity = tenant;
  visits.clear();
  tools.length = 0;
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: {
    async registerTool(definition: NativePageTool, { signal }: { signal: AbortSignal }) {
      tools.push({ definition, signal });
    },
  } });
  localStorage.setItem("rocketmq-sre-operator-preferences.v1", JSON.stringify({ locale: "en-US", timeZone: "UTC" }));
  read.mockReset().mockImplementation(async query => page(query));
  stream.mockReset().mockImplementation(() => new Promise<void>(() => undefined));
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(document, "modelContext");
  localStorage.clear();
});

it("corrects a missed update in 33 seconds with an open stream and a five-second response budget", async () => {
  render(tree("/"));
  await tick();
  expect(stream).toHaveBeenCalledTimes(1);
  expect(screen.getByText("Item 1")).toBeVisible();
  read.mockImplementationOnce(async query => {
    await new Promise(resolve => setTimeout(resolve, 5000));
    return page(query, { items: [item(8)] });
  });
  await tick(27_999);
  expect(read).toHaveBeenCalledTimes(1);
  await tick(1);
  expect(read).toHaveBeenCalledTimes(2);
  await tick(5000);
  expect(screen.getByText("Item 8")).toBeVisible();
  expect(Date.now() - start).toBe(33_000);
  expect(await invoke()).toMatchObject({ items: [{ id: id(8) }], observed_at: time(start + 33_000) });
  expect(read).toHaveBeenCalledTimes(2);
});

it("checks a later page without replacing it until the operator accepts new results", async () => {
  render(tree());
  await tick();
  fireEvent.click(screen.getByRole("button", { name: "Next page" }));
  await tick();
  expect(screen.getByText("Item 2")).toBeVisible();
  read.mockImplementationOnce(async query => page(query, { has_updates: true }));
  await tick(28_000);
  expect(read.mock.lastCall?.[0]).toMatchObject({ cursor: token(2), compare: true, mode: "follow" });
  expect(screen.getByText(/New results available/)).toBeVisible();
  expect(screen.getByText("Item 2")).toBeVisible();
  expect(screen.queryByText("Item 1")).toBeNull();
  read.mockImplementationOnce(async query => page(query, { items: [item(7)] }));
  fireEvent.click(screen.getByRole("button", { name: "View latest first page" }));
  await tick();
  expect(screen.getByText("Item 7")).toBeVisible();
  expect(read.mock.lastCall?.[0].cursor).toBeUndefined();
  expect(screen.queryByText(/New results/)).toBeNull();
});

it("handles an older server explicitly and offers manual refresh without switching protocols", async () => {
  render(tree());
  await tick();
  fireEvent.click(screen.getByRole("button", { name: "Next page" }));
  await tick();
  read.mockRejectedValueOnce(new ApiError(400, "invalid_request", "Unsupported"));
  await tick(28_000);
  expect(screen.getByText(/cannot check a frozen page/)).toBeVisible();
  expect(screen.getByText("Item 2")).toBeVisible();
  expect(screen.queryByText("Legacy fallback")).toBeNull();
  const calls = read.mock.calls.length;
  await tick(30_000);
  expect(read).toHaveBeenCalledTimes(calls);
  fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
  await tick();
  expect(screen.getByText("Item 1")).toBeVisible();
});

it("does not advance a fixed window on timers or focus", async () => {
  render(tree("/incidents?window_start=2026-12-26T09:00:00Z&window_end=2026-12-27T09:00:00Z"));
  await tick();
  await tick(60_000);
  window.dispatchEvent(new Event("focus"));
  await tick();
  expect(read).toHaveBeenCalledTimes(1);
  expect(stream).not.toHaveBeenCalled();
  expect(read.mock.calls[0][0]).toMatchObject({ mode: "absolute", to: time(start) });
});

it("reports a fresh tool watermark using the same scope, ordering, v1 keys and bounded results", async () => {
  const items = Array.from({ length: 26 }, (_, i) => item(i + 1));
  read.mockImplementation(async query => page(query, { items, next_cursor: null }));
  render(tree("/incidents?duty_status=new&duty_severity=critical&duty_owner=reader"));
  await tick();
  const expected = screen.getAllByRole("link", { name: /^Item / }).slice(0, 25)
    .map(link => new URL(link.getAttribute("href")!, location.origin).pathname.split("/").at(-1));
  const result = await invoke() as { incidents: { id: string }[] };
  expect(Object.keys(result).sort()).toEqual(["has_more", "incidents", "observed_at", "partial"]);
  expect(result).toMatchObject({ observed_at: time(start), partial: false, has_more: true });
  expect(result.incidents.map(row => row.id)).toEqual(expected);
  expect(result.incidents[0]).toMatchObject({ partial: true, stale: false });
  expect(read.mock.lastCall?.[0]).toMatchObject({ owner: "reader", status: "new", severity: "critical" });
  expect(read.mock.lastCall?.[0].cursor).toBeUndefined();
  expect(read.mock.lastCall?.[0].preserve_cursor).toBe(token(1));
  await tick(1000);
  read.mockImplementationOnce(async query => page(query, { partial: true, next_cursor: null }));
  expect(await invoke()).toMatchObject({ observed_at: time(start + 1000), partial: true, has_more: true });
  expect(screen.getAllByRole("link", { name: /^Item / })).toHaveLength(26);
});

it("keeps the on-screen root through repeated live reads and reauthorizes later pages without preserving a second root", async () => {
  render(tree());
  await tick();
  expect(read.mock.calls[0][0].preserve_cursor).toBeUndefined();
  for (let i = 0; i < 4; i++) {
    read.mockImplementationOnce(async query => page(query, { first_cursor: token(10 + i) }));
    await invoke();
    expect(read.mock.lastCall?.[0].preserve_cursor).toBe(token(1));
  }
  fireEvent.click(screen.getByRole("button", { name: "Next page" }));
  await tick();
  expect(screen.getByText("Item 2")).toBeVisible();
  await invoke();
  expect(read.mock.lastCall?.[0].cursor).toBe(token(2));
  expect(read.mock.lastCall?.[0].preserve_cursor).toBeUndefined();
});

it("uses the visible cursor only for a legacy parameter rejection, never after a denial", async () => {
  render(tree());
  await tick();
  read.mockRejectedValueOnce(new ApiError(400, "invalid_request", "Unsupported"));
  expect(await invoke()).toMatchObject({ observed_at: time(start) });
  expect(read.mock.calls[1][0].preserve_cursor).toBe(token(1));
  expect(read.mock.calls[2][0].cursor).toBe(token(1));
  expect(read.mock.calls[2][0].preserve_cursor).toBeUndefined();
  read.mockRejectedValueOnce(new ApiError(403, "duty_scope_mismatch", "Forbidden"));
  await act(async () => { await expect(invoke()).rejects.toThrow(); });
  expect(read).toHaveBeenCalledTimes(4);
  expect(active()).toBeUndefined();
  expect(screen.queryByText("Item 1")).toBeNull();
});

it("keeps has_more on the truncated last overview page without issuing a tool read", async () => {
  read.mockImplementationOnce(async query => page(query, { partial: true, next_cursor: null }));
  render(tree("/"));
  await tick();
  expect(await invoke()).toMatchObject({ partial: true, has_more: true });
  expect(read).toHaveBeenCalledTimes(1);
});

it("cancels a tenant's in-flight tool and timer, drops a late completion and removes tools on sign-out", async () => {
  const app = render(tree());
  await tick();
  const previous = active()!;
  let finish!: () => void;
  read.mockImplementationOnce(query => new Promise(resolve => {
    finish = () => resolve(page(query, { items: [item(99)] }));
  }));
  const pending = invoke(previous).catch(() => "cancelled");
  await tick();
  const signal = read.mock.lastCall?.[1];
  identity = id(80);
  app.rerender(tree());
  await tick();
  expect(signal?.aborted).toBe(true);
  expect(await pending).toBe("cancelled");
  await expect(invoke(previous)).rejects.toThrow();
  finish();
  await tick();
  expect(screen.queryByText("Item 99")).toBeNull();
  expect(active()).toBeDefined();
  identity = "";
  app.rerender(tree());
  await tick();
  expect(active()).toBeUndefined();
  const count = read.mock.calls.length;
  await tick(60_000);
  expect(read).toHaveBeenCalledTimes(count);
});

it("stops background reads and native calls as soon as a recheck loses authorization", async () => {
  const app = render(tree());
  await tick();
  const tool = active()!;
  read.mockRejectedValueOnce(new ApiError(403, "cluster_not_allowed", "private"));
  await tick(28_000);
  expect(active()).toBeUndefined();
  await expect(invoke(tool)).rejects.toThrow();
  expect(screen.queryByText("Item 1")).toBeNull();
  expect(screen.getByText(/cannot view/)).toBeVisible();
  await tick(60_000);
  expect(read).toHaveBeenCalledTimes(2);
  app.unmount();
});

const versioned = (version: string) => active()!.execute({ version }, { signal: new AbortController().signal });

it("keeps v1 boolean fields and 25-item bounds while allowing explicit v2 on the same projection", async () => {
  const items = Array.from({ length: 26 }, (_, index) => item(index + 1));
  read.mockImplementation(async query => page(query, { items, next_cursor: null }));
  render(tree());
  await tick();
  const original = await invoke() as { incidents: object[] };
  expect(await versioned("v1")).toEqual(original);
  expect(Object.keys(original).sort()).toEqual(["has_more", "incidents", "observed_at", "partial"]);
  expect(Object.keys(original.incidents[0]).sort()).toEqual(["id", "partial", "severity", "stale", "status", "updated_at"]);
  expect(original.incidents[0]).toMatchObject({ partial: true, stale: false });
  const upgraded = await versioned("v2") as { incidents: { id: string }[] };
  expect(upgraded).toMatchObject({
    schema_version: "rocketmq-sre.incident-queue.v2", partial: false, has_more: true, observed_at: time(start),
  });
  expect(upgraded.incidents.map(row => row.id)).toEqual(items.slice(0, 25).map(row => row.id));
  expect(upgraded.incidents[0]).toMatchObject({
    revision_count: 1, coverage_partial: false, source_gaps: [], partial: true, stale: false,
  });
  const calls = read.mock.calls.length;
  await expect(versioned("v3")).rejects.toThrow();
  expect(read).toHaveBeenCalledTimes(calls);
});

it("separates missing, zero, incomplete diagnosis and evidence coverage in both the inbox and v2", async () => {
  const items = [
    { ...item(1), diagnosis_summary: null },
    { ...item(2), diagnosis_summary: {
      revision_count: 0, latest_diagnosis_partial: null, observed_at: null,
      valid_until: null, source_gaps: ["no_diagnosis"],
    } },
    { ...item(3), diagnosis_summary: {
      ...item(3).diagnosis_summary!, latest_diagnosis_partial: true,
      source_gaps: ["incomplete_evidence"],
    } },
    { ...item(4), diagnosis_summary: {
      ...item(4).diagnosis_summary!, source_gaps: ["private-upstream-reason"],
    } },
  ];
  read.mockImplementation(async query => page(query, { items, next_cursor: null }));
  render(tree());
  await tick();
  const rows = screen.getAllByRole("row").slice(1);
  expect(within(rows[0]).getByText("Revision count unknown")).toBeVisible();
  expect(within(rows[0]).getByText("Diagnosis summary unavailable")).toBeVisible();
  expect(within(rows[0]).queryByText("0")).toBeNull();
  expect(within(rows[1]).getByText("0")).toBeVisible();
  expect(within(rows[2]).getByText(/Partial diagnosis/)).toBeVisible();
  expect(within(rows[2]).getByText("Incomplete evidence coverage")).toBeVisible();
  expect(within(rows[3]).getByText("Evidence coverage unknown")).toBeVisible();
  expect(within(rows[3]).getByText("Unverified summary")).toBeVisible();
  expect(document.body.textContent).not.toContain("private-upstream-reason");
  expect(screen.getByRole("button", { name: "Refresh" })).toBeEnabled();
  await expect(invoke()).rejects.toThrow("The scoped incident queue is unavailable.");
  await expect(versioned("v1")).rejects.toThrow("The scoped incident queue is unavailable.");
  const upgraded = await versioned("v2");
  expect(upgraded).toMatchObject({
    partial: false, has_more: false,
    incidents: [
      { id: id(1), revision_count: null, partial: null, stale: null, coverage_partial: null, source_gaps: ["summary_missing"] },
      { id: id(2), revision_count: 0, partial: null, stale: null, coverage_partial: null, source_gaps: ["no_diagnosis"] },
      { id: id(3), revision_count: 1, partial: true, stale: false, coverage_partial: true, source_gaps: ["incomplete_evidence"] },
      { id: id(4), revision_count: 1, partial: false, stale: false, coverage_partial: null, source_gaps: ["unverified"] },
    ],
  });
  expect(JSON.stringify(upgraded)).not.toContain("private-upstream-reason");
});

it("expires evidence one millisecond after the inclusive deadline without advancing a fixed page", async () => {
  const row = item(1);
  row.diagnosis_summary!.valid_until = time(start + 1000);
  read.mockImplementation(async query => page(query, { items: [row], next_cursor: null }));
  render(tree("/incidents?window_start=2026-12-26T09:00:00Z&window_end=2026-12-27T09:00:00Z"));
  await tick();
  await tick(1000);
  expect(screen.getByText(/Current evidence/)).toBeVisible();
  expect(await versioned("v2")).toMatchObject({ incidents: [{ revision_count: 1, stale: false }] });
  const calls = read.mock.calls.length;
  await tick(1);
  expect(screen.getByText(/Stale evidence/)).toBeVisible();
  expect(screen.getByText("Revision count unknown")).toBeVisible();
  expect(read).toHaveBeenCalledTimes(calls);
  expect(await versioned("v2")).toMatchObject({
    incidents: [{ revision_count: null, partial: null, stale: true, source_gaps: ["evidence_stale"] }],
  });
  await expect(invoke()).rejects.toThrow("The scoped incident queue is unavailable.");
});

it("keeps overview output unchanged and rejects version arguments on the overview tool", async () => {
  render(tree("/"));
  await tick();
  expect(Object.keys(await invoke()).sort()).toEqual([
    "has_more", "incident_count", "investigation_count", "items", "observed_at", "partial", "pending_evidence_count",
  ]);
  await expect(versioned("v2")).rejects.toThrow();
  expect(read).toHaveBeenCalledTimes(1);
});
