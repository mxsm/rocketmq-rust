import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createBrowserRouter, Outlet, RouterProvider } from "react-router-dom";

import { ApiError, type SreApi } from "@/api/client";
import type { DutyQueuePage, DutyQueueQuery, DutyQueueRow } from "@/api/types";
import { WorkspaceScopeProvider } from "@/context/WorkspaceScopeContext";
import { demoClusters } from "@/data/demo";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID } from "@/data/phase1Demo";
import { DutyQueue } from "@/features/investigations/DutyQueue";
import { IncidentsPage } from "@/pages/WorkflowPages";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { PilotPageToolBoundary } from "@/test/PilotPageToolBoundary";
import type { NativePageTool } from "@/webmcp/native";

import { calendarBounds } from "./scope";

const start = "2026-12-27T09:00:00.000Z";
const tenant = DEMO_TENANT_ID;
const cluster = DEMO_CLUSTER_ID;
const session = { subject: "reader", tenantId: tenant, clusterIds: [cluster], roles: ["operator"] };
const read = vi.fn<NonNullable<SreApi["listDutyQueue"]>>();
const legacy = vi.fn();
const api = { listDutyQueue: read, listIncidents: legacy, listInvestigations: legacy };
const tools: { definition: NativePageTool; signal: AbortSignal }[] = [];
let refresh: (() => Promise<void>) | undefined;

vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({ status: "authenticated", session, hasClusterScope: (id: string) => id === cluster }),
}));
vi.mock("@/data/SreDataContext", () => ({
  useSreData: () => ({ api, clusters: demoClusters, demoMode: false }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({
  useWorkflowProgress: (id: string, action: () => Promise<void>) => {
    refresh = id ? action : undefined;
    return { transport: "sse" };
  },
}));

const id = (index: number) => "33333333-3333-4333-8333-" + String(index).padStart(12, "0");
const cursor = (n: number) => "dq1." + id(1000 + n);
function row(n: number): DutyQueueRow {
  return {
    id: id(n), kind: "incident", group: "critical_unacked", carry_over: false,
    title: "Urgent item " + n, resource: "topic/orders", severity: "critical",
    status: "new", updated_at: start, due_at: null, owner: "alice",
    diagnosis_summary: {
      revision_count: 1, latest_diagnosis_partial: false, source_gaps: [], observed_at: start,
      valid_until: new Date(Date.parse(start) + 300_000).toISOString(),
    },
  };
}
function snapshot(query: DutyQueueQuery, changes: Partial<DutyQueuePage> = {}): DutyQueuePage {
  const all = query.mode === "all";
  const second = query.cursor === cursor(3);
  const first = query.view === "incidents" ? cursor(4) : query.cursor ? cursor(2) : cursor(1);
  return {
    schema_version: "rocketmq-sre.duty-queue.v1",
    cluster_id: cluster, history: query.history, view: query.view, mode: query.mode,
    observed_at: new Date().toISOString(), expires_at: new Date(Date.now() + 120_000).toISOString(),
    window_start: all ? null : query.from ?? new Date(Date.now() - 86_400_000).toISOString(),
    window_end: all ? null : query.to ?? new Date().toISOString(),
    counts: [{ group: "critical_unacked", total: 9, carry_over: false, first_cursor: cursor(2) }],
    items: second ? [row(9)] : Array.from({ length: query.view === "incidents" ? 9 : 8 }, (_, i) => row(i + 1)),
    partial: false, warnings: [], first_cursor: first, incidents_cursor: cursor(4),
    next_cursor: query.view === "incidents" || second ? null : cursor(3),
    ...changes,
  };
}

function open(path = "/", locale = "en-US") {
  localStorage.setItem("rocketmq-sre-operator-preferences.v1", JSON.stringify({ locale, timeZone: "UTC" }));
  history.replaceState({}, "", path);
  const router = createBrowserRouter([{
    element: <WorkspaceScopeProvider><PilotPageToolBoundary>
      <input aria-label="Draft" defaultValue="" />
      <div data-testid="scroll"><Outlet /></div>
    </PilotPageToolBoundary></WorkspaceScopeProvider>,
    children: [
      { index: true, element: <DutyQueue /> },
      { path: "incidents", element: <IncidentsPage /> },
      { path: "incidents/:incidentId", element: <p>Incident detail</p> },
      { path: "investigations/:id", element: <p>Investigation detail</p> },
    ],
  }]);
  return render(<OperatorPreferencesProvider><RouterProvider router={router} /></OperatorPreferencesProvider>);
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date(start));
  read.mockReset().mockImplementation(async query => snapshot(query));
  legacy.mockReset().mockResolvedValue({ items: [], observed_at: start, partial: false, warnings: [] });
  tools.length = 0;
  refresh = undefined;
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(document, "modelContext");
  localStorage.clear();
});

it("advances live items on the server watermark without moving a sibling form, focus or scroll", async () => {
  const user = userEvent.setup();
  open();
  await screen.findByText("Urgent item 1");
  expect(read.mock.calls[0][0]).toMatchObject({ mode: "follow", view: "overview", history: false });
  const draft = screen.getByLabelText("Draft");
  await user.type(draft, "in progress");
  const scroll = screen.getByTestId("scroll");
  scroll.scrollTop = 213;
  vi.setSystemTime(Date.parse(start) + 1000);
  read.mockImplementationOnce(async query => snapshot(query, { items: [
    { ...row(10), title: "New at T+1" }, { ...row(1), title: "Updated at T+1" },
  ] }));
  act(() => { void refresh?.(); });
  await screen.findByText("New at T+1");
  expect(screen.getByText("Updated at T+1")).toBeVisible();
  expect(screen.getByLabelText("Draft")).toBe(draft);
  expect(draft).toHaveFocus();
  expect(draft).toHaveValue("in progress");
  expect(scroll.scrollTop).toBe(213);
  expect(location.search).toBe("");
  expect(read.mock.lastCall?.[0].cursor).toBeUndefined();
});

it("pins an explicit historical window through refresh and rejects stale results from the prior range", async () => {
  let finish!: () => void;
  read.mockImplementationOnce(query => new Promise(resolve => {
    finish = () => resolve(snapshot(query, { items: [{ ...row(99), title: "Stale result" }] }));
  }));
  const user = userEvent.setup();
  open("/incidents?window_start=2026-12-20T10:00:00Z&window_end=2026-12-21T10:00:00Z");
  expect(read.mock.calls[0][0]).toMatchObject({
    mode: "absolute", from: "2026-12-20T10:00:00.000Z", to: "2026-12-21T10:00:00.000Z",
  });
  expect(refresh).toBeUndefined();
  vi.setSystemTime(Date.parse(start) + 1000);
  await user.selectOptions(screen.getByRole("combobox", { name: "Duty time range" }), "all");
  await screen.findByText("Urgent item 1");
  expect(read.mock.calls[0][1]?.aborted).toBe(true);
  await act(async () => finish());
  expect(screen.queryByText("Stale result")).toBeNull();
  expect(screen.getByText(/All dates · Workspace/)).toBeVisible();
  await user.selectOptions(screen.getByRole("combobox", { name: "Duty time range" }), "absolute");
  await screen.findByText("Urgent item 1");
  expect(screen.getByText(/Historical state cannot/)).toBeVisible();
  await user.click(screen.getByRole("button", { name: "Refresh" }));
  await screen.findByText("Urgent item 1");
  expect(read.mock.lastCall?.[0]).toEqual(read.mock.calls[0][0]);
});

it("uses the same eight IDs and group count on keyboard handoff, replays pages and omits all handles from navigation", async () => {
  const user = userEvent.setup();
  open("/?cluster_id=" + cluster + "&resource_kind=topic&resource_key=orders", "zh-CN");
  const group = await screen.findByRole("link", { name: /严重未接手 9/ });
  const order = () => within(screen.getByRole("table")).getAllByRole("link").map(link => link.getAttribute("href"));
  const first = order();
  expect(first).toHaveLength(8);
  expect(group.getAttribute("href")).not.toContain("dq1.");
  group.focus();
  await user.keyboard("{Enter}");
  await screen.findByRole("heading", { name: "全部优先项" });
  await screen.findByText("Urgent item 1");
  expect(read.mock.lastCall?.[0]).toMatchObject({ cursor: cursor(2), mode: "follow", resource: "topic/orders" });
  expect(order()).toEqual(first);
  expect(screen.getByRole("navigation", { name: "值班分组" })).toHaveTextContent(/严重未接手\s*9/);
  screen.getByRole("button", { name: "下一页" }).focus();
  await user.keyboard("{Enter}");
  const tail = await screen.findByRole("link", { name: "Urgent item 9" });
  expect(read.mock.lastCall?.[0].cursor).toBe(cursor(3));
  expect(screen.queryByText("Urgent item 1")).toBeNull();
  const detail = new URL(tail.getAttribute("href")!, location.origin);
  expect(detail.searchParams.get("window_end")).toBe(start);
  expect(detail.searchParams.has("duty_mode")).toBe(false);
  expect(location.search).not.toContain("cursor");
  expect(location.search).not.toContain("dq1.");
  screen.getByRole("button", { name: "上一页" }).focus();
  await user.keyboard("{Enter}");
  await screen.findByText("Urgent item 1");
  expect(read.mock.lastCall?.[0].cursor).toBe(cursor(2));
  expect(order()).toEqual(first);
});

it("reconstructs a group deep link, freezes the investigation window and refuses an expired return", async () => {
  const user = userEvent.setup();
  read.mockImplementation(async query => snapshot(query, {
    items: [{ ...row(1), title: "Investigation", group: "needs_evidence", kind: "investigation", status: "needs_evidence" }],
    counts: [{ group: "needs_evidence", carry_over: false, total: 1, first_cursor: cursor(7) }],
    next_cursor: null,
  }));
  const path = "/incidents?duty_mode=follow&duty_view=overview&duty_group=needs_evidence&cursor=forged";
  open(path);
  const link = await screen.findByRole("link", { name: "Investigation" });
  expect(read.mock.calls.map(([query]) => query.cursor)).toEqual([undefined, cursor(7)]);
  await user.click(link);
  expect(await screen.findByText("Investigation detail")).toBeVisible();
  expect(new URLSearchParams(location.search).get("window_end")).toBe(start);
  vi.setSystemTime(Date.parse(start) + 121_000);
  act(() => {
    history.replaceState({}, "", path);
    window.dispatchEvent(new PopStateEvent("popstate"));
  });
  expect(await screen.findByText(/snapshot has expired/)).toBeVisible();
  expect(read).toHaveBeenCalledTimes(2);
  expect(legacy).not.toHaveBeenCalled();
});

it("never downgrades a forbidden request, including revocation on page two", async () => {
  const user = userEvent.setup();
  const error = new ApiError(403, "cluster_not_allowed", "private");
  read.mockRejectedValueOnce(error);
  open("/incidents?duty_view=overview");
  await screen.findByText(/cannot view/);
  await user.click(screen.getByRole("button", { name: "Refresh" }));
  await screen.findByText("Urgent item 1");
  read.mockRejectedValueOnce(error);
  await user.click(screen.getByRole("button", { name: "Next page" }));
  await screen.findByText(/cannot view/);
  expect(screen.queryByText("Urgent item 1")).toBeNull();
  expect(legacy).not.toHaveBeenCalled();
});

it("allows compatibility paging only when the initial endpoint is missing", async () => {
  read.mockRejectedValueOnce(new ApiError(404, "not_found", "Unavailable."));
  open();
  await screen.findByText(/Legacy filters/);
  await waitFor(() => expect(legacy).toHaveBeenCalledTimes(2));
});

it("limits native reads to the current authorized page and revokes the old registration after navigating", async () => {
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: {
    async registerTool(definition: NativePageTool, { signal }: { signal: AbortSignal }) {
      tools.push({ definition, signal });
    },
  } });
  const user = userEvent.setup();
  open();
  const active = () => tools.filter(tool => !tool.signal.aborted);
  await waitFor(() => expect(active()[0]?.definition.name).toBe("get_duty_overview"));
  const old = active()[0];
  const run = (tool: NativePageTool, input = {}) => tool.execute(input, { signal: new AbortController().signal });
  const overview = await run(old.definition) as { items: { id: string }[] };
  expect(overview.items.map((item: { id: string }) => item.id)).toEqual(Array.from({length: 8}, (_, i) => id(i + 1)));
  expect(read).toHaveBeenCalledTimes(1);
  await user.click(screen.getByRole("link", { name: /Incident queue/ }));
  await waitFor(() => expect(active()[0]?.definition.name).toBe("list_incident_queue"));
  expect(old.signal.aborted).toBe(true);
  const current = active()[0].definition;
  expect(read.mock.lastCall?.[0].cursor).toBe(cursor(4));
  const result = await run(current) as { incidents: object[] };
  expect(result.incidents).toHaveLength(9);
  expect(read.mock.lastCall?.[0].cursor).toBe(cursor(4));
  const calls = read.mock.calls.length;
  await run(current, { cursor: "unauthorized" }).catch(() => undefined);
  expect(read).toHaveBeenCalledTimes(calls);
});

it("calculates exclusive midnight bounds in the selected operator zone, including daylight transitions", () => {
  expect(calendarBounds("2026-12-27", "Asia/Shanghai")).toEqual({
    from: "2026-12-26T16:00:00.000Z", to: "2026-12-27T16:00:00.000Z",
  });
  expect(calendarBounds("2026-03-08", "America/New_York")).toEqual({
    from: "2026-03-08T05:00:00.000Z", to: "2026-03-09T04:00:00.000Z",
  });
  expect(calendarBounds("2026-02-30", "UTC")).toBeUndefined();
});

it("carries the selected civil day into the same snapshot on keyboard navigation", async () => {
  const user = userEvent.setup();
  open("/?duty_mode=calendar&duty_day=2026-12-27");
  const inbox = await screen.findByRole("link", { name: /Incident queue/ });
  expect(inbox.getAttribute("href")).toContain("duty_day=2026-12-27");
  inbox.focus();
  await user.keyboard("{Enter}");
  await screen.findByText("Urgent item 9");
  const { from, to } = read.mock.calls[0][0];
  expect(read.mock.calls.at(-1)?.[0]).toMatchObject({
    mode: "calendar", view: "incidents", from, to, cursor: cursor(4),
  });
});

it("explains the missing diagnosis in Chinese and keeps manual refresh available without WebMCP", async () => {
  const user = userEvent.setup();
  read.mockImplementationOnce(async query => snapshot(query, {
    items: [{ ...row(1), diagnosis_summary: null }], next_cursor: null,
  }));
  open("/incidents", "zh-CN");
  expect(await screen.findByText("修订数未知")).toBeVisible();
  expect(screen.getByText("未提供诊断摘要")).toBeVisible();
  expect(screen.getByText("证据覆盖未知")).toBeVisible();
  expect(screen.queryByText("0")).toBeNull();
  await user.click(screen.getByRole("button", { name: "刷新" }));
  await screen.findAllByText(/诊断完整 · 证据有效/);
  expect(screen.queryByText("未提供诊断摘要")).toBeNull();
  expect(read).toHaveBeenCalledTimes(2);
});
