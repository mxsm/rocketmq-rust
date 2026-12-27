import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiError, type SreApi } from "@/api/client";
import type { CollectionEnvelope, DutyIncidentPage, IncidentView, WorkflowListOptions } from "@/api/types";
import {
  DEMO_CLUSTER_ID,
  DEMO_TENANT_ID,
  phase1Incidents,
} from "@/data/phase1Demo";
import { IncidentsPage } from "@/pages/WorkflowPages";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";

interface RegisteredTool {
  name: string;
  execute: (
    input: unknown,
    options: { signal: AbortSignal },
  ) => Promise<unknown>;
}
const registerTool =
  vi.fn<
    (tool: RegisteredTool, options: { signal: AbortSignal }) => Promise<void>
  >();
const listIncidents =
  vi.fn<
    (
      clusterId: string,
      signal?: AbortSignal,
      options?: WorkflowListOptions,
    ) => Promise<CollectionEnvelope<IncidentView>>
  >();
const listDutyIncidents = vi.fn<NonNullable<SreApi["listDutyIncidents"]>>();
const getIncident = vi.fn();
const api: Pick<SreApi, "listIncidents" | "listDutyIncidents" | "getIncident"> = { listIncidents, getIncident };
let allowed: boolean;
let identity: string;
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    status: "authenticated",
    session: {
      tenantId: DEMO_TENANT_ID,
      subject: "operator-a",
      roles: ["diagnose"],
      clusterIds: allowed ? [DEMO_CLUSTER_ID] : [],
    },
  }),
}));
vi.mock("@/context/WorkspaceScopeContext", () => ({
  useWorkspaceScope: () => ({ scopeKey: identity, clusterId: DEMO_CLUSTER_ID, invalid: false }),
}));
vi.mock("@/hooks/useClusterScope", () => ({
  useClusterScope: () => ({
    clusterId: DEMO_CLUSTER_ID,
    clusters: [
      {
        id: DEMO_CLUSTER_ID,
        external_cluster_key: "rmq-prod-cn",
        environment: "demo",
      },
    ],
    setClusterId: vi.fn(),
  }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({
  useWorkflowProgress: () => ({ transport: "sse" }),
}));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ api, demoMode: true }) }));

function page() {
  return (
    <MemoryRouter>
      <OperatorPreferencesProvider>
        <PageToolBoundary><IncidentsPage /></PageToolBoundary>
      </OperatorPreferencesProvider>
    </MemoryRouter>
  );
}

beforeEach(() => {
  allowed = true;
  identity = "tenant/operator-a/cluster";
  delete api.listDutyIncidents;
  listDutyIncidents.mockReset();
  getIncident.mockReset();
  listIncidents.mockReset().mockResolvedValue(structuredClone(phase1Incidents));
  registerTool.mockReset().mockResolvedValue(undefined);
  window.localStorage.clear();
  window.localStorage.setItem(
    "rocketmq-sre-operator-preferences.v1",
    JSON.stringify({ locale: "en-US", timeZone: "UTC" }),
  );
});

afterEach(() => {
  vi.useRealTimers();
  Reflect.deleteProperty(document, "modelContext");
  vi.unstubAllGlobals();
  window.localStorage.clear();
});

function dutyPage(): DutyIncidentPage {
  const now = Date.now();
  return {
    schema_version: "rocketmq-sre.duty-incidents.v1",
    observed_at: new Date(now).toISOString(),
    expires_at: new Date(now + 60_000).toISOString(),
    partial: false, warnings: [], next_cursor: null,
    items: [{
      incident: phase1Incidents.items[0].incident,
      diagnosis_summary: {
        revision_count: 2,
        latest_diagnosis_partial: false,
        observed_at: new Date(now - 1_000).toISOString(),
        valid_until: new Date(now + 10_000).toISOString(),
        source_gaps: [],
      },
    }],
  };
}

describe("duty incident summaries", () => {
  beforeEach(() => {
    api.listDutyIncidents = listDutyIncidents;
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool } });
  });

  it("renders 2, zero and unknown from one batch with no detail reads, and refuses unknown v1 flags", async () => {
    const batch = dutyPage();
    const incident = phase1Incidents.items[1].incident;
    batch.items.push(
      { incident, diagnosis_summary: {
        revision_count: 0, latest_diagnosis_partial: null, observed_at: null, valid_until: null, source_gaps: [],
      } },
      { incident: { ...incident, id: "missing" }, diagnosis_summary: null },
      { incident: { ...incident, id: "gap" }, diagnosis_summary: {
        revision_count: null, latest_diagnosis_partial: null, observed_at: null, valid_until: null,
        source_gaps: ["internal-only"],
      } },
      { incident: { ...incident, id: "foreign", tenant_id: "another" }, diagnosis_summary: null },
      { incident: { ...incident, id: "wrong", cluster_id: "another" }, diagnosis_summary: null },
    );
    listDutyIncidents.mockResolvedValue(batch);
    render(page());
    expect(await screen.findByText("Diagnosis revisions")).toHaveTextContent("Diagnosis revisions 2");
    expect(screen.getByText("No revisions")).toHaveTextContent("No revisions 0");
    expect(screen.getAllByText("Revision count unknown")).toHaveLength(2);
    expect(screen.queryByText("internal-only")).not.toBeInTheDocument();
    expect(screen.queryByText("Stale evidence")).not.toBeInTheDocument();
    expect(screen.getAllByRole("listitem")).toHaveLength(4);
    expect(listDutyIncidents).toHaveBeenCalledTimes(1);
    const tool = registerTool.mock.calls.at(-1)![0];
    await expect(tool.execute({}, { signal: new AbortController().signal }))
      .rejects.toThrow("The scoped incident queue is unavailable.");
    const result = await tool.execute({ version: "v2" }, { signal: new AbortController().signal });
    expect(result).toMatchObject({
      schema_version: "rocketmq-sre.incident-queue.v2",
      // Filtering the two out-of-scope rows marks the envelope incomplete.
      observed_at: batch.observed_at, partial: true, has_more: false,
      incidents: expect.arrayContaining([
        expect.objectContaining({ revision_count: 2, partial: false, stale: false, coverage_partial: false }),
        expect.objectContaining({ revision_count: 0, partial: null, stale: null, source_gaps: ["no_diagnosis"] }),
        expect.objectContaining({ id: "missing", revision_count: null, partial: null, stale: null, source_gaps: ["summary_missing"] }),
        expect.objectContaining({ id: "gap", revision_count: null, source_gaps: ["unverified"] }),
      ]),
    });
    expect(JSON.stringify(result)).not.toContain("internal-only");
    expect(JSON.stringify(result)).not.toMatch(/"id":"(wrong|foreign)"/);
    expect(listIncidents).not.toHaveBeenCalled();
    expect(getIncident).not.toHaveBeenCalled();
  });

  it("expires quality and the page without another request or using alert timestamps", async () => {
    vi.useFakeTimers();
    const batch = dutyPage();
    listDutyIncidents.mockResolvedValue(batch);
    await act(async () => { render(page()); });
    expect(screen.getByText("Diagnosis revisions")).toHaveTextContent("Diagnosis revisions 2");
    const [tool, registration] = registerTool.mock.calls.at(-1)!;
    expect(await tool.execute({}, { signal: new AbortController().signal })).toEqual({
      observed_at: batch.observed_at, partial: false, has_more: false,
      incidents: [{ id: batch.items[0].incident.id, severity: "critical",
        status: batch.items[0].incident.status, updated_at: batch.items[0].incident.updated_at,
        partial: false, stale: false }],
    });
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    expect(screen.getByText("Diagnosis revisions")).toHaveTextContent("Diagnosis revisions 2");
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    expect(screen.getByText("Revision count unknown")).toBeVisible();
    expect(screen.getByText("Stale evidence")).toBeVisible();
    await act(async () => { await vi.advanceTimersByTimeAsync(49_999); });
    expect(screen.queryByRole("listitem")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Refresh" })).toBeVisible();
    expect(registration.signal.aborted).toBe(true);
    expect(listDutyIncidents).toHaveBeenCalledTimes(2);
  });

  it("pins page one for tool reads and return navigation, without a second initial request", async () => {
    const first = { ...dutyPage(), first_cursor: "duty.start", next_cursor: "duty.next" };
    const next = { ...first, items: [], next_cursor: null };
    listDutyIncidents.mockImplementation(async (_cluster, _signal, options) =>
      options?.cursor === "duty.next" ? next : first,
    );
    const user = userEvent.setup();
    render(page());
    await screen.findByText("Diagnosis revisions");
    expect(listDutyIncidents).toHaveBeenCalledTimes(1);
    await registerTool.mock.calls.at(-1)![0].execute({}, { signal: new AbortController().signal });
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByText("No matches on this page")).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Previous page" }));
    await screen.findByText("Diagnosis revisions");
    expect(listDutyIncidents.mock.calls.map(([, , options]) => options?.cursor))
      .toEqual([undefined, "duty.start", "duty.next", "duty.start"]);
    listDutyIncidents.mockRejectedValueOnce(new ApiError(404, "missing", "private"));
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByRole("alert")).toBeVisible();
    expect(listIncidents).not.toHaveBeenCalled();
  });

  it("discards the old snapshot on 409, restarts on page one and clears rows on revocation", async () => {
    const batch = { ...dutyPage(), next_cursor: "duty.next" };
    listDutyIncidents.mockResolvedValueOnce(batch)
      .mockRejectedValueOnce(new ApiError(409, "expired", "private"))
      .mockResolvedValueOnce(batch)
      .mockRejectedValueOnce(new ApiError(403, "denied", "private"));
    const user = userEvent.setup();
    render(page());
    await user.click(await screen.findByRole("button", { name: "Next page" }));
    expect(await screen.findByText(/snapshot has expired/)).toBeVisible();
    expect(screen.queryByRole("listitem")).not.toBeInTheDocument();
    expect(listDutyIncidents).toHaveBeenLastCalledWith(
      DEMO_CLUSTER_ID, expect.any(AbortSignal), { cursor: "duty.next", limit: 50 },
    );
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await screen.findByText("Diagnosis revisions");
    expect(listDutyIncidents.mock.calls.at(-1)?.[2]?.cursor).toBeUndefined();
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByRole("alert")).toBeVisible();
    expect(screen.queryByRole("listitem")).not.toBeInTheDocument();
    expect(listIncidents).not.toHaveBeenCalled();
  });

  it.each([404, 405])("keeps legacy cursors separate on initial HTTP %s", async (status) => {
    listDutyIncidents.mockRejectedValue(new ApiError(status, "missing", "private"));
    listIncidents.mockResolvedValueOnce({ ...phase1Incidents, next_cursor: "legacy" });
    const user = userEvent.setup();
    render(page());
    expect(await screen.findAllByText("Revision count unknown")).toHaveLength(2);
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(listIncidents).toHaveBeenLastCalledWith(
      DEMO_CLUSTER_ID, expect.any(AbortSignal), { cursor: "legacy", limit: 50 },
    );
    expect(listDutyIncidents).toHaveBeenCalledTimes(1);
    expect(getIncident).not.toHaveBeenCalled();
  });
});

describe("incident queue", () => {
  it("finds item 51 by keyboard, preserving the page filters for the tool and return trip", async () => {
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool } });
    const first = structuredClone(phase1Incidents);
    const last = structuredClone(phase1Incidents);
    first.items = Array.from({ length: 50 }, (_, i) => {
      const row = structuredClone(first.items[0]);
      row.incident.id = "resolved-" + i;
      row.incident.status = "resolved";
      return row;
    });
    first.partial = true;
    first.next_cursor = first.items[49].incident.id;
    last.items = [last.items[0]];
    listIncidents.mockImplementation(async (_, _signal, options) =>
      options?.cursor ? last : first,
    );
    const user = userEvent.setup();
    render(page());
    await screen.findByText("50 / 50 incidents");
    await user.selectOptions(screen.getByRole("combobox", { name: "Status" }), "diagnosing");
    await user.selectOptions(screen.getByRole("combobox", { name: /Incident update date/ }), "2026-07-27");
    expect(await screen.findByText("No matches on this page")).toBeVisible();
    expect(screen.getByText("More incidents are available.")).toBeVisible();
    expect(screen.queryByText("No incidents yet")).not.toBeInTheDocument();
    expect(listIncidents).toHaveBeenCalledTimes(1);
    expect(listIncidents).toHaveBeenCalledWith(DEMO_CLUSTER_ID, expect.any(AbortSignal));
    const firstTool = registerTool.mock.calls.at(-1)![1];
    screen.getByRole("button", { name: "Next page" }).focus();
    await user.keyboard("{Enter}");
    await screen.findByRole("link", { name: /View incident · orders/ });
    expect(firstTool.signal.aborted).toBe(true);
    expect(screen.getByRole("combobox", { name: "Status" })).toHaveValue("diagnosing");
    expect(screen.getByRole("combobox", { name: /Incident update date/ })).toHaveValue("2026-07-27");
    const tool = registerTool.mock.calls.at(-1)![0];
    expect(await tool.execute({ version: "v2" }, { signal: new AbortController().signal })).toMatchObject({
      has_more: false,
      incidents: [{ id: last.items[0].incident.id }],
    });
    expect(listIncidents).toHaveBeenLastCalledWith(
      DEMO_CLUSTER_ID, expect.any(AbortSignal), { cursor: first.next_cursor, limit: 50 },
    );
    await user.click(screen.getByRole("button", { name: "Previous page" }));
    expect(await screen.findByText("No matches on this page")).toBeVisible();
    expect(listIncidents).toHaveBeenLastCalledWith(DEMO_CLUSTER_ID, expect.any(AbortSignal));
  });

  it("prevents cursor cycles, preserves absent owner choices and resets paging with the workspace", async () => {
    const first = { ...phase1Incidents, next_cursor: "next" };
    const repeated = { ...first, items: [first.items[1]] };
    listIncidents.mockImplementation(async (_, _signal, options) =>
      options?.cursor ? repeated : first,
    );
    const user = userEvent.setup();
    const view = render(page());
    await screen.findByRole("link", { name: /orders/ });
    const owner = screen.getByRole("combobox", { name: "Owner" });
    await user.selectOptions(owner, "messaging-platform");
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByText("Page incomplete. Refresh to try again.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Next page" })).toBeDisabled();
    expect(owner).toHaveValue("messaging-platform");
    identity = "tenant/operator-b/cluster";
    view.rerender(page());
    await screen.findByRole("link", { name: /orders/ });
    expect(screen.getByRole("combobox", { name: "Owner" })).toHaveValue("all");
    expect(listIncidents).toHaveBeenLastCalledWith(DEMO_CLUSTER_ID, expect.any(AbortSignal));
  });

  it("separates empty, incomplete and denied pages and revokes the previous tool", async () => {
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool } });
    const user = userEvent.setup();
    listIncidents
      .mockResolvedValueOnce({ ...phase1Incidents, items: [], partial: true })
      .mockResolvedValueOnce({ ...phase1Incidents, items: [] })
      .mockResolvedValueOnce({ ...phase1Incidents, next_cursor: "next" })
      .mockRejectedValueOnce(new ApiError(403, "scope_denied", "private detail"));
    const view = render(page());
    expect(await screen.findByText("Page incomplete. Refresh to try again.")).toBeVisible();
    expect(screen.queryByText("No incidents yet")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(await screen.findByText("No incidents yet")).toBeVisible();
    identity = "tenant/operator-b/cluster";
    view.rerender(page());
    await screen.findByRole("link", { name: /orders/ });
    const registration = registerTool.mock.calls.at(-1)![1];
    await user.click(screen.getByRole("button", { name: "Next page" }));
    expect(await screen.findByRole("alert")).toBeVisible();
    expect(screen.queryByRole("listitem")).not.toBeInTheDocument();
    expect(screen.queryByText("private detail")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Previous page" })).not.toBeInTheDocument();
    expect(registration.signal.aborted).toBe(true);
    expect(registerTool.mock.calls.at(-1)![1].signal.aborted).toBe(true);
  });

  it("clears visible rows if the tool observes lost access before the next refresh", async () => {
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool } });
    render(page());
    await screen.findByRole("link", { name: /orders/ });
    const [tool, registration] = registerTool.mock.calls.at(-1)!;
    listIncidents.mockRejectedValueOnce(new ApiError(403, "scope_denied", "private detail"));
    await act(async () => {
      await expect(tool.execute({}, { signal: new AbortController().signal }))
        .rejects.toThrow("Access to the current page scope is denied.");
    });
    expect(screen.getByRole("alert")).toBeVisible();
    expect(screen.queryByRole("listitem")).not.toBeInTheDocument();
    expect(screen.queryByText("2 / 2 incidents")).not.toBeInTheDocument();
    expect(registration.signal.aborted).toBe(true);
  });

  it("keeps the manual timeline usable without WebMCP, with real local dates, filters and accessible detail links", async () => {
    window.localStorage.setItem(
      "rocketmq-sre-operator-preferences.v1",
      JSON.stringify({ locale: "en-US", timeZone: "Asia/Shanghai" }),
    );
    const records = structuredClone(phase1Incidents);
    records.items[1].incident.updated_at = "2026-07-27T20:10:00Z";
    listIncidents.mockResolvedValue(records);
    const user = userEvent.setup();
    render(page());
    const first = await screen.findByRole("link", {
      name: /View incident · orders/,
    });
    expect(first).toHaveAttribute(
      "href",
      "/incidents/" + records.items[0].incident.id,
    );
    const rows = screen.getAllByRole("listitem");
    expect(rows).toHaveLength(2);
    expect(screen.getByText(/All dates · Asia\/Shanghai/)).toBeVisible();
    expect(screen.getByText(/Last successful read/)).toHaveTextContent("16:42");
    expect(within(rows[0]).getByText("16:42")).toBeInTheDocument();
    expect(within(rows[0]).getByText("Partial diagnosis")).toBeInTheDocument();
    expect(within(rows[0]).getByText("Evidence expiry unknown")).toBeInTheDocument();
    expect(within(rows[1]).getByText("Evidence quality unknown")).toBeInTheDocument();
    expect(screen.queryByText("Stale evidence")).not.toBeInTheDocument();
    expect(within(rows[1]).getByText("04:10")).toBeInTheDocument();
    const dates = screen.getByRole("combobox", {
      name: /Incident update date/,
    });
    await user.selectOptions(dates, "2026-07-28");
    expect(screen.getAllByRole("listitem")).toHaveLength(1);
    expect(
      screen.getByRole("link", { name: /Controller/ }),
    ).toBeInTheDocument();
    await user.type(screen.getByRole("searchbox"), "orders");
    expect(
      screen.getByText("No incidents match these filters"),
    ).toBeInTheDocument();
    await user.selectOptions(dates, "");
    expect(
      screen.getByRole("link", { name: /View incident · orders/ }),
    ).toBeInTheDocument();
  });

  it("applies visible filters to scoped tool reads, rejects invalid inputs and discards revoked in-flight results", async () => {
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", {
      configurable: true,
      value: { registerTool },
    });
    const view = render(page());
    const firstTool = registerTool.mock.calls[0][0];
    const call = { signal: new AbortController().signal };
    await expect(
      firstTool.execute({ cluster_id: "another-cluster" }, call),
    ).rejects.toThrow("empty object");
    const user = userEvent.setup();
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Severity" }),
      "critical",
    );
    expect(registerTool.mock.calls[0][1].signal.aborted).toBe(true);
    const tool = registerTool.mock.calls.at(-1)![0];
    await expect(tool.execute({ version: "v3" }, call)).rejects.toThrow("version");
    await expect(tool.execute({ version: "v2", limit: 100 }, call)).rejects.toThrow("empty object");
    await expect(tool.execute({}, call)).rejects.toThrow("The scoped incident queue is unavailable.");
    const result = await tool.execute({ version: "v2" }, call);
    expect(result).toMatchObject({
      incidents: [
        {
          id: phase1Incidents.items[0].incident.id,
          severity: "critical",
          partial: true,
          stale: null,
        },
      ],
    });
    expect(JSON.stringify(result)).not.toContain("messaging-platform");
    expect(listIncidents).toHaveBeenLastCalledWith(
      DEMO_CLUSTER_ID,
      expect.any(AbortSignal),
    );
    listIncidents.mockRejectedValueOnce(
      new Error("sensitive backend error detail"),
    );
    await expect(tool.execute({}, call)).rejects.toThrow(
      /^The scoped incident queue is unavailable\.$/,
    );

    let finish!: (value: CollectionEnvelope<IncidentView>) => void;
    listIncidents.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finish = resolve;
        }),
    );
    const pending = tool.execute({ version: "v2" }, call);
    identity = "tenant/operator-b/cluster";
    view.rerender(page());
    const aborted = expect(pending).rejects.toMatchObject({
      name: "AbortError",
    });
    await act(async () => {
      finish(phase1Incidents);
    });
    await aborted;
    const registration = registerTool.mock.calls.at(-1)![1].signal;
    view.unmount();
    expect(registration.aborted).toBe(true);
  });

  it("does not offer tools or issue reads for an unauthorized cluster", async () => {
    allowed = false;
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", {
      configurable: true,
      value: { registerTool },
    });
    render(page());
    await waitFor(() =>
      expect(screen.getByRole("alert")).toBeInTheDocument(),
    );
    expect(registerTool).not.toHaveBeenCalled();
    expect(listIncidents).not.toHaveBeenCalled();
  });

  it("returns the visible queue in order and flags the 25-row cutoff independently of partial data", async () => {
    vi.stubGlobal("isSecureContext", true);
    Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool } });
    const records = dutyPage();
    records.items[0].diagnosis_summary!.latest_diagnosis_partial = true;
    records.items = Array.from({ length: 26 }, (_, i) => {
      const view = structuredClone(records.items[0]);
      view.incident = structuredClone(phase1Incidents.items[i % 2].incident);
      view.incident.id = "incident-" + i;
      return view;
    });
    api.listDutyIncidents = listDutyIncidents;
    listDutyIncidents.mockResolvedValue(records);
    render(page());
    await screen.findAllByRole("listitem");
    const links = screen.getAllByRole("link", { name: /View incident/ });
    const tool = registerTool.mock.calls.at(-1)![0];
    expect(tool.name).toBe("list_incident_queue");
    const result = await tool.execute({}, { signal: new AbortController().signal });
    expect(result).toEqual({
      observed_at: records.observed_at,
      partial: false,
      has_more: true,
      incidents: links.slice(0, 25).map((link) => ({
        id: link.getAttribute("href")!.split("/").at(-1),
        status: expect.any(String),
        severity: expect.any(String),
        updated_at: expect.any(String),
        partial: true,
        stale: false,
      })),
    });
    expect(screen.getAllByText("Partial diagnosis")).toHaveLength(26);
    expect(await tool.execute({ version: "v1" }, { signal: new AbortController().signal })).toEqual(result);
    const optIn = await tool.execute({ version: "v2" }, { signal: new AbortController().signal });
    expect(optIn).toMatchObject({ partial: false, has_more: true });
    expect(optIn).toHaveProperty("incidents.length", 25);
  });
});
