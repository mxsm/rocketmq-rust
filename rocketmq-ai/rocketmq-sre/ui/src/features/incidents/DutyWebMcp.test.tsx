import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createBrowserRouter, Link, Outlet, RouterProvider } from "react-router-dom";

import type { SreApi } from "@/api/client";
import { ApiError } from "@/api/client";
import { WorkspaceScopeProvider } from "@/context/WorkspaceScopeContext";
import { demoClusters } from "@/data/demo";
import { createMockSreApi } from "@/data/mockApi";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Evidence, phase1Incidents, phase1Investigations } from "@/data/phase1Demo";
import { DutyQueue } from "@/features/investigations/DutyQueue";
import { EvidenceExplorerPage } from "@/pages/EvidenceExplorerPage";
import { IncidentDetailPage, IncidentsPage } from "@/pages/WorkflowPages";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import type { NativePageTool } from "@/webmcp/native";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";

const session = { subject: "reader", tenantId: DEMO_TENANT_ID, clusterIds: [DEMO_CLUSTER_ID], roles: ["diagnose"] };
const scopeQuery = "?cluster_id=" + DEMO_CLUSTER_ID + "&window_start=2026-07-27T00%3A00%3A00Z&window_end=2026-07-28T00%3A00%3A00Z";
const tools: { definition: NativePageTool; signal: AbortSignal }[] = [];
let api: SreApi;

vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    status: "authenticated", mode: "development", session,
    hasClusterScope: (id: string) => session.clusterIds.includes(id),
  }),
}));
vi.mock("@/data/SreDataContext", () => ({
  useSreData: () => ({ api, demoMode: true, clusters: demoClusters }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => ({ transport: "sse" }) }));

beforeEach(() => {
  tools.length = 0;
  api = createMockSreApi();
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: {
    async registerTool(definition: NativePageTool, { signal }: { signal: AbortSignal }) {
      tools.push({ definition, signal });
    },
  } });
});
afterEach(() => {
  Reflect.deleteProperty(document, "modelContext");
  vi.unstubAllGlobals();
});

function open(path = "/") {
  window.history.replaceState({}, "", path + scopeQuery);
  const router = createBrowserRouter([{
    element: (
      <WorkspaceScopeProvider><PageToolBoundary>
        <Link to={"/incidents" + scopeQuery}>Incident inbox</Link>
        <Outlet />
      </PageToolBoundary></WorkspaceScopeProvider>
    ),
    children: [
      { index: true, element: <DutyQueue /> },
      { path: "incidents", element: <IncidentsPage /> },
      { path: "incidents/:incidentId", element: <IncidentDetailPage /> },
      { path: "evidence", element: <EvidenceExplorerPage /> },
    ],
  }]);
  return render(<OperatorPreferencesProvider><RouterProvider router={router} /></OperatorPreferencesProvider>);
}

async function active(name: string) {
  return waitFor(() => {
    const registered = tools.filter(({ signal }) => !signal.aborted);
    expect(registered.map(({ definition }) => definition.name)).toEqual([name]);
    return registered[0].definition;
  });
}

const invoke = (tool: NativePageTool) => tool.execute({}, { signal: new AbortController().signal });

it("follows the duty workflow and reads only the authorized incident and evidence snapshots", async () => {
  const incident = phase1Incidents.items[0];
  const evidence = phase1Evidence.items[0];
  const user = userEvent.setup();
  const source = vi.spyOn(api, "listInvestigations").mockResolvedValue(phase1Investigations);
  const incidents = vi.spyOn(api, "listIncidents").mockResolvedValue(phase1Incidents);
  const event = { ...incident.timeline[0], incident_id: incident.incident.id, event_type: "notification_delivery",
    actor: { subject: "system:notification-outbox" }, summary: "Notification delivered" };
  const detail = vi.spyOn(api, "getIncident").mockResolvedValue({
    ...incident, timeline: [
      ...incident.timeline,
      { ...event, id: "legacy", details: { status: "delivered" } },
      { ...event, id: "receipt", event_type: "notification_receiver_receipt", actor: {subject: "system:notification-receipt"}, details: {delivery_id:"delivery"} },
      { ...event, id: "ack", event_type: "incident_acknowledge", actor: {subject:"operator"}, details:{metadata:{delivery_id:"delivery"}} },
      { ...event, id: "accepted", details: { status: "delivered", channel: "signed_webhook", http_status: 204 } },
      { ...event, id: "unsupported", details: { status: "failed", error_code: "channel_transport_unavailable" } },
      { ...event, id: "foreign", cluster_id: "another-cluster", details: { status: "retry_scheduled" } },
    ],
  });
  const metadata = vi.spyOn(api, "getEvidence").mockResolvedValue(evidence);
  const list = vi.spyOn(api, "listEvidence");
  const content = vi.spyOn(api, "getEvidenceContent");
  open();
  const overview = await active("get_duty_overview");
  expect(await invoke(overview)).toMatchObject({ incident_count: 2, partial: false });
  expect(source).toHaveBeenCalledTimes(1);
  expect(incidents).toHaveBeenCalledTimes(1);

  await user.click(screen.getByRole("link", { name: "Incident inbox" }));
  const queue = await active("list_incident_queue");
  await expect(invoke(queue)).rejects.toThrow("The scoped incident queue is unavailable.");
  expect(await queue.execute({ version: "v2" }, { signal: new AbortController().signal })).toMatchObject({
    incidents: phase1Incidents.items.map(({ incident: { id } }) => expect.objectContaining({ id })),
  });
  await expect(invoke(overview)).rejects.toMatchObject({ name: "AbortError" });
  await user.click(await screen.findByRole("link", { name: new RegExp(incident.incident.title) }));
  const summary = await active("get_incident_summary");
  const initialReads = detail.mock.calls.length;
  expect(await invoke(summary)).toMatchObject({
    id: incident.incident.id, status: incident.incident.status, revision_count: 1, evidence_count: 2,
    notification_attempts: { receiver_accepted: 1, failed: 1, retry_scheduled: 0, unverified: 1 }, partial: true,
    signed_receipt_delivery_count: 1, human_acknowledged_delivery_count: 1,
  });
  expect(detail).toHaveBeenCalledTimes(initialReads);
  expect(screen.getByText("通知送达未核实")).toBeVisible();
  expect(screen.getByText("已记录接收端签名回执")).toBeVisible();
  expect(screen.getByText("值班人员已从通知接手事件")).toBeVisible();
  expect(screen.getByText("Webhook 接收端已受理（HTTP 204）")).toBeVisible();
  expect(screen.getByText("通知渠道未接通，未发送")).toBeVisible();

  await user.click(screen.getByRole("link", { name: evidence.evidence_id }));
  const result = await invoke(await active("list_evidence_metadata"));
  expect(result).toEqual({
    observed_at: evidence.observed_at, partial: false, has_more: false,
    evidence: [{ id: evidence.evidence_id, source_category: evidence.exposure, observed_at: evidence.observed_at, availability: "available", outside_window: expect.any(Boolean) }],
  });
  await expect(invoke(summary)).rejects.toMatchObject({ name: "AbortError" });
  expect(metadata).toHaveBeenCalledTimes(1);
  expect(list).not.toHaveBeenCalled();
  expect(content).not.toHaveBeenCalled();
});

it("uses the evidence list's filters and reports only the visible authorized metadata", async () => {
  const records = structuredClone(phase1Evidence);
  records.items.push({ ...records.items[0], tenant_id: "other", evidence_id: "foreign" });
  const list = vi.spyOn(api, "listEvidence").mockResolvedValue(records);
  const user = userEvent.setup();
  open("/evidence");
  const old = await active("list_evidence_metadata");
  await user.type(screen.getByRole("searchbox"), "broker.runtime");
  const tool = await active("list_evidence_metadata");
  expect(await invoke(tool)).toMatchObject({ evidence: [{ id: records.items[1].evidence_id }] });
  expect(await screen.findByText("broker.runtime")).toBeVisible();
  await expect(invoke(old)).rejects.toMatchObject({ name: "AbortError" });
  expect(list).toHaveBeenCalledTimes(1);
});

it("preserves unknown counts when one duty source is offline and declines a denied source", async () => {
  const investigations = vi.spyOn(api, "listInvestigations").mockRejectedValue(new Error("unavailable"));
  vi.spyOn(api, "listIncidents").mockResolvedValue(phase1Incidents);
  const view = open();
  const tool = await active("get_duty_overview");
  expect(await invoke(tool)).toMatchObject({
    incident_count: 2, investigation_count: null, pending_evidence_count: null, partial: true,
  });
  view.unmount();
  investigations.mockRejectedValue(new ApiError(403, "denied", "private diagnostic"));
  open();
  await screen.findByRole("alert");
  expect(tools.filter(({ signal }) => !signal.aborted)).toHaveLength(0);
});

it("withholds an incident summary for an object belonging to another tenant", async () => {
  const view = structuredClone(phase1Incidents.items[0]);
  view.incident.tenant_id = "other";
  vi.spyOn(api, "getIncident").mockResolvedValue(view);
  open("/incidents/" + view.incident.id);
  await screen.findByRole("alert");
  expect(tools).toHaveLength(0);
});
