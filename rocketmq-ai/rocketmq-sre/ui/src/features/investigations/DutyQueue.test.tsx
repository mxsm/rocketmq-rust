import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";

import { ApiError } from "@/api/client";
import {
  DEMO_CLUSTER_ID,
  DEMO_TENANT_ID,
  phase1Incidents,
  phase1Investigations,
} from "@/data/phase1Demo";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { DutyQueue } from "./DutyQueue";

const api = vi.hoisted(() => ({ listInvestigations: vi.fn(), listIncidents: vi.fn() }));
let scopeKey = "initial-scope";
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ api }) }));
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({ session: { tenantId: DEMO_TENANT_ID } }),
}));
vi.mock("@/context/WorkspaceScopeContext", () => ({
  useWorkspaceScope: () => ({
    scopeKey,
    clusterId: DEMO_CLUSTER_ID,
    window: { start: "2026-07-27T00:00:00Z", end: "2026-07-28T00:00:00Z" },
    searchFor: () => "?demo=1",
  }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => undefined }));

function queue() {
  return (
    <MemoryRouter>
      <OperatorPreferencesProvider>
        <DutyQueue />
      </OperatorPreferencesProvider>
    </MemoryRouter>
  );
}

function openQueue() {
  return render(queue());
}

beforeEach(() => {
  scopeKey = "initial-scope";
  api.listInvestigations.mockReset().mockResolvedValue({ ...phase1Investigations, items: [] });
  api.listIncidents.mockReset().mockResolvedValue(phase1Incidents);
});

it("shows evidence requests first and distinguishes incidents from investigations by status and updated time", async () => {
  const investigations = structuredClone(phase1Investigations);
  investigations.items[1].investigation.status = "needs_evidence";
  api.listInvestigations.mockResolvedValue(investigations);
  api.listIncidents.mockResolvedValue(phase1Incidents);
  openQueue();

  const [, first, second] = within(await screen.findByRole("table")).getAllByRole("row");
  expect(within(first).getByRole("cell", { name: "调查" })).toBeVisible();
  expect(within(first).getByRole("cell", { name: "待补证" })).toBeVisible();
  expect(within(first).getByRole("link")).toHaveAttribute(
    "href",
    `/investigations/${investigations.items[1].investigation.id}?demo=1`,
  );
  expect(within(second).getByRole("cell", { name: "事件" })).toBeVisible();
  expect(within(second).getByRole("cell", { name: "诊断中" })).toBeVisible();
  expect(within(second).getByText(/16:42/)).toHaveAttribute(
    "datetime",
    phase1Incidents.items[0].incident.updated_at,
  );
});

it("shows an unknown count for an unavailable source and keeps the other source's records", async () => {
  api.listInvestigations.mockRejectedValue(new Error("offline"));
  api.listIncidents.mockResolvedValue(phase1Incidents);
  openQueue();

  const notice = await screen.findByRole("alert");
  expect(notice).toHaveTextContent("调查数据暂不可用");
  expect(within(notice).getByRole("button", { name: "刷新" })).toBeVisible();
  expect(screen.getByText("调查", { selector: ".duty-queue-summary span" })).toHaveTextContent("—");
  expect(screen.getByText("事件", { selector: ".duty-queue-summary span" })).toHaveTextContent("2");
  expect(within(screen.getByRole("table")).getAllByRole("link")).toHaveLength(2);
  expect(screen.getByText("待补证", { selector: ".duty-queue-summary span" })).toHaveTextContent("—");
});

it("keeps absent legacy revision lists unknown and offers a manual refresh", async () => {
  const page = structuredClone(phase1Incidents);
  for (const item of page.items) item.diagnosis_revisions = [];
  api.listIncidents.mockResolvedValue(page);
  openQueue();
  const table = await screen.findByRole("table");
  expect(within(table).getAllByText("修订数未知 · 未提供诊断摘要")).toHaveLength(2);
  expect(within(table).queryByText(/诊断修订 0|证据已过期/)).not.toBeInTheDocument();
  await userEvent.setup().click(screen.getByRole("button", { name: "刷新" }));
  expect(api.listIncidents).toHaveBeenCalledTimes(2);
});

it("lets keyboard users reach an open incident behind 50 resolved items without declaring an empty queue", async () => {
  const user = userEvent.setup();
  const first = structuredClone(phase1Incidents);
  first.items = Array.from({ length: 50 }, (_, index) => {
    const view = structuredClone(phase1Incidents.items[0]);
    view.incident.id = `incident-${index}`;
    view.incident.status = "resolved";
    return view;
  });
  first.next_cursor = first.items[49].incident.id;
  first.partial = true;
  api.listIncidents.mockResolvedValueOnce(first).mockResolvedValueOnce({
    ...phase1Incidents, items: [phase1Incidents.items[1]],
  });
  const view = openQueue();
  const next = await screen.findByRole("button", { name: "事件 下一页" });
  expect(screen.getByText(/本页没有匹配项，仍有更多记录/)).toBeVisible();
  expect(screen.queryByText("当前范围内没有待跟进事项")).toBeNull();
  expect(api.listIncidents).toHaveBeenCalledTimes(1);
  next.focus();
  await user.keyboard("{Enter}");
  expect(await screen.findByText(phase1Incidents.items[1].incident.title)).toBeVisible();
  expect(api.listIncidents).toHaveBeenLastCalledWith(
    DEMO_CLUSTER_ID, expect.any(AbortSignal), { cursor: first.next_cursor, limit: 50 },
  );
  expect(api.listInvestigations).toHaveBeenCalledTimes(1);
  expect(screen.getByRole("button", { name: "事件 上一页" })).toBeEnabled();
  expect(screen.getByText(/已到末页/)).toBeVisible();
  expect(screen.queryByText(/部分工作项尚未返回/)).toBeNull();
  scopeKey = "new-window";
  view.rerender(queue());
  await screen.findByText(phase1Incidents.items[0].incident.title);
  expect(api.listIncidents).toHaveBeenLastCalledWith(DEMO_CLUSTER_ID, expect.any(AbortSignal));
  expect(screen.queryByRole("button", { name: "事件 上一页" })).toBeNull();
});

it("withdraws both sources on a denied investigation page even after a successful initial read", async () => {
  const user = userEvent.setup();
  api.listInvestigations.mockResolvedValueOnce({ ...phase1Investigations, next_cursor: "next" })
    .mockRejectedValueOnce(new ApiError(403, "denied", "private backend details"));
  openQueue();
  await screen.findByText(phase1Incidents.items[0].incident.title);
  await user.click(screen.getByRole("button", { name: "调查 下一页" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("没有该集群权限");
  expect(screen.queryByRole("table")).toBeNull();
  expect(screen.getByText("事件", { selector: ".duty-queue-summary span" })).toHaveTextContent("—");
  expect(screen.queryByText(/private backend details/)).toBeNull();
  expect(api.listIncidents).toHaveBeenCalledTimes(1);
  expect(api.listInvestigations).toHaveBeenLastCalledWith(
    DEMO_CLUSTER_ID, expect.any(AbortSignal), { cursor: "next", limit: 50 },
  );
  await user.click(screen.getByRole("button", { name: "重试" }));
  await screen.findByText(phase1Incidents.items[0].incident.title);
  expect(api.listInvestigations).toHaveBeenLastCalledWith(DEMO_CLUSTER_ID, expect.any(AbortSignal));
  expect(api.listIncidents).toHaveBeenCalledTimes(2);
});

it("shows the cluster, absolute time window, zone and last read even when both matches are outside the window", async () => {
  const outside = structuredClone(phase1Incidents);
  for (const { incident } of outside.items) incident.updated_at = "2026-07-29T00:00:00Z";
  api.listIncidents.mockResolvedValue(outside);
  openQueue();
  expect(await screen.findByText("当前范围内没有待跟进事项")).toBeVisible();
  expect(screen.getByText("事件", { selector: ".duty-queue-summary span" })).toHaveTextContent("0");
  expect(screen.getByText(DEMO_CLUSTER_ID)).toBeVisible();
  expect(screen.getByText(/Asia\/Shanghai/)).toBeVisible();
  for (const value of ["2026-07-27T00:00:00Z", "2026-07-28T00:00:00Z", outside.observed_at]) {
    expect(document.querySelector(`time[datetime="${value}"]`)).toBeVisible();
  }
});

it("distinguishes partial data without a continuation from a complete empty page", async () => {
  api.listIncidents.mockResolvedValue({ ...phase1Incidents, items: [], partial: true });
  openQueue();
  expect(await screen.findByText(/部分工作项尚未返回/)).toBeVisible();
  expect(screen.queryByText("当前范围内没有待跟进事项")).toBeNull();
  expect(screen.queryByRole("button", { name: /下一页/ })).toBeNull();
});

it("keeps the eight-item preview and stops at a repeated cursor without losing the way back", async () => {
  const user = userEvent.setup();
  const many = structuredClone(phase1Incidents);
  many.items = Array.from({ length: 9 }, (_, index) => {
    const view = structuredClone(phase1Incidents.items[0]);
    view.incident.id = `incident-${index}`;
    return view;
  });
  many.next_cursor = "repeat";
  api.listIncidents.mockResolvedValue(many).mockResolvedValueOnce(many)
    .mockResolvedValueOnce({ ...many, items: [] });
  openQueue();
  expect(within(await screen.findByRole("table")).getAllByRole("link")).toHaveLength(8);
  await user.click(screen.getByRole("button", { name: "事件 下一页" }));
  expect(await screen.findByText(/本页没有匹配项，可回看上一页/)).toBeVisible();
  expect(screen.getByRole("button", { name: "事件 下一页" })).toBeDisabled();
  await user.click(screen.getByRole("button", { name: "事件 上一页" }));
  expect(within(await screen.findByRole("table")).getAllByRole("link")).toHaveLength(8);
  expect(api.listIncidents).toHaveBeenCalledTimes(3);
  expect(api.listInvestigations).toHaveBeenCalledTimes(1);
});
