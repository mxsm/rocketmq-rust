import { render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";

import {
  DEMO_CLUSTER_ID,
  DEMO_TENANT_ID,
  phase1Incidents,
  phase1Investigations,
} from "@/data/phase1Demo";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { DutyQueue } from "./DutyQueue";

const api = vi.hoisted(() => ({ listInvestigations: vi.fn(), listIncidents: vi.fn() }));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ api }) }));
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({ session: { tenantId: DEMO_TENANT_ID } }),
}));
vi.mock("@/context/WorkspaceScopeContext", () => ({
  useWorkspaceScope: () => ({
    clusterId: DEMO_CLUSTER_ID,
    window: { start: "2026-07-27T00:00:00Z", end: "2026-07-28T00:00:00Z" },
    searchFor: () => "?demo=1",
  }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => undefined }));

function openQueue() {
  render(
    <MemoryRouter>
      <OperatorPreferencesProvider>
        <DutyQueue />
      </OperatorPreferencesProvider>
    </MemoryRouter>,
  );
}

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
});
