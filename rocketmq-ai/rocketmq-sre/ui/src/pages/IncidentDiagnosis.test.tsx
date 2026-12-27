import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createBrowserRouter, Outlet, RouterProvider } from "react-router-dom";

import { createHttpSreApi, type SreApi } from "@/api/client";
import { WorkspaceScopeProvider } from "@/context/WorkspaceScopeContext";
import { demoClusters } from "@/data/demo";
import { createMockSreApi } from "@/data/mockApi";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Incidents } from "@/data/phase1Demo";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import receipts from "../../../tests/fixtures/diagnosis/receipts.v1.json";

import { IncidentDetailPage } from "./WorkflowPages";

const session = { subject: "reader", tenantId: DEMO_TENANT_ID, clusterIds: [DEMO_CLUSTER_ID], roles: ["diagnose"] };
const { incident_id: id, revision } = receipts.synchronous;
const detail = {
  incident: { ...phase1Incidents.items[0].incident, id },
  timeline: [],
  diagnosis_revisions: [],
};
const persisted = {
  ...detail,
  // The GET may already include another operator's newer revision.
  diagnosis_revisions: [revision, receipts.confirmed.revision],
};
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const request = vi.fn<typeof fetch>();
let api: SreApi;

vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    status: "authenticated", mode: "development", session,
    hasClusterScope: (cluster: string) => session.clusterIds.includes(cluster),
  }),
}));
vi.mock("@/data/SreDataContext", () => ({
  useSreData: () => ({ api, demoMode: true, clusters: demoClusters }),
}));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => ({ transport: "sse" }) }));

beforeEach(() => {
  window.history.replaceState({}, "", `/incidents/${id}?cluster_id=${DEMO_CLUSTER_ID}`);
  session.subject = "reader";
  // Route both the POST and the authorized reread through the real HTTP decoder.
  const http = createHttpSreApi();
  api = { ...createMockSreApi(), diagnoseIncident: http.diagnoseIncident, getIncident: http.getIncident };
  vi.stubGlobal("fetch", request.mockReset().mockResolvedValueOnce(json(detail)));
});

afterEach(() => { vi.unstubAllGlobals(); });

function page() {
  const router = createBrowserRouter([{
    element: <WorkspaceScopeProvider><Outlet /></WorkspaceScopeProvider>,
    children: [{ path: "incidents/:incidentId", element: <IncidentDetailPage /> }],
  }]);
  return <OperatorPreferencesProvider><RouterProvider router={router} /></OperatorPreferencesProvider>;
}

async function start() {
  const user = userEvent.setup();
  const rendered = render(page());
  await screen.findByRole("heading", { name: detail.incident.title });
  await user.click(screen.getByRole("button", { name: "运行只读诊断" }));
  return { user, rendered };
}

function methods() {
  return request.mock.calls.map(([, init]) => init?.method);
}

it("links a synchronous diagnosis to its own persisted revision even after another revision arrives", async () => {
  request.mockResolvedValueOnce(json(receipts.synchronous)).mockResolvedValueOnce(json(persisted));
  await start();
  expect(await screen.findByText(/诊断已完成 · 修订 2/)).toBeVisible();
  const link = await screen.findByRole("link", { name: "查看修订" });
  expect(link).toHaveAttribute("href", `#diagnosis-${revision.id}`);
  expect(document.getElementById(`diagnosis-${revision.id}`)).toHaveTextContent("Revision 2");
  expect(document.body).not.toHaveTextContent(/undefined|NaN|正在排队/);
  expect(methods()).toEqual(["GET", "POST", "GET"]);
});

it("waits for the historical queued dispatch without claiming completion", async () => {
  request.mockResolvedValueOnce(json(receipts.queued));
  await start();
  expect(await screen.findByText(/诊断正在排队/)).toBeVisible();
  expect(document.body).not.toHaveTextContent(/undefined|诊断已完成/);
  expect(methods()).toEqual(["GET", "POST"]);
});

it.each(["lost", "unknown", "foreign"])("only retries GET after a %s response and a failed reread", async (kind) => {
  let saved = false;
  request.mockImplementationOnce(async () => {
    saved = true;
    if (kind === "lost") throw new DOMException("response lost", "TimeoutError");
    return json(kind === "unknown" ? receipts.unknownVersion : {
      ...receipts.synchronous, revision: { ...revision, incident_id: "other" },
    });
  }).mockResolvedValueOnce(json({}, 503)).mockImplementationOnce(async () => json(saved ? persisted : detail));
  const { user } = await start();
  await screen.findByText("后端暂不可用");
  expect(screen.getByText(/诊断结果待核对/)).toBeVisible();
  expect(screen.queryByRole("button", { name: "运行只读诊断" })).toBeNull();
  expect(methods()).toEqual(["GET", "POST", "GET"]);
  await user.click(screen.getByRole("button", { name: "重新读取事件" }));
  expect(await screen.findByText("Revision 2")).toBeVisible();
  expect(document.body).not.toHaveTextContent(/undefined|NaN|诊断已完成|正在排队/);
  expect(methods()).toEqual(["GET", "POST", "GET", "GET"]);
  expect(request.mock.calls.map(([path]) => path)).toEqual([
    `/v1/incidents/${id}`, `/v1/incidents/${id}/diagnose`, `/v1/incidents/${id}`, `/v1/incidents/${id}`,
  ]);
});

it("clears the previous incident and receipt on denied reread", async () => {
  request.mockResolvedValueOnce(json(receipts.synchronous)).mockResolvedValueOnce(json(receipts.forbidden, 403));
  await start();
  await screen.findByText("当前身份没有该集群权限");
  expect(screen.queryByText(detail.incident.title)).toBeNull();
  expect(document.body).not.toHaveTextContent(/诊断已完成|查看修订|运行只读诊断/);
  expect(methods()).toEqual(["GET", "POST", "GET"]);
});

it.each(["POST", "GET"])("discards late %s data and aborts work on principal change", async (pending) => {
  let finish!: (response: Response) => void;
  if (pending === "GET") request.mockResolvedValueOnce(json(receipts.synchronous));
  request.mockImplementationOnce(() => new Promise<Response>((resolve) => { finish = resolve; }))
    .mockResolvedValueOnce(json({ ...detail, incident: { ...detail.incident, title: "New principal" } }));
  const { rendered } = await start();
  await waitFor(() => expect(finish).toBeDefined());
  const signal = request.mock.calls.at(-1)?.[1]?.signal;
  session.subject = "another";
  rendered.rerender(page());
  await screen.findByRole("heading", { name: "New principal" });
  expect(signal?.aborted).toBe(true);
  await act(async () => finish(json(pending === "GET" ? persisted : receipts.synchronous)));
  expect(document.body).not.toHaveTextContent(/诊断已完成|查看修订|Revision 2/);
  expect(methods()).toEqual(pending === "GET" ? ["GET", "POST", "GET", "GET"] : ["GET", "POST", "GET"]);
});

it("shows bounded scores and links only explicit, visible finding evidence", async () => {
  const denied = "hidden-evidence-id";
  const item = {
    ...revision, evidence_ids: ["E-1"],
    hypotheses: [...revision.hypotheses, {title:"Legacy reading", confidence:0.72, status:"contradicted"}],
    rule_result: {findings:[{
      supporting_evidence: [{evidence_id: denied,relation:"supports"}],
      counter_evidence: [{evidence_id:"E-1",relation:"contradicts"},{evidence_id:denied,relation:"contradicts"}],
    }]},
  };
  request.mockResolvedValueOnce(json(receipts.synchronous)).mockResolvedValueOnce(json({...detail, diagnosis_revisions:[item]}));
  await start();
  expect(await screen.findAllByText("72%")).toHaveLength(2);
  expect(screen.getByText("Consumer backlog is growing")).toBeVisible();
  expect(screen.getByRole("link", {name:"E-1"})).toHaveAttribute("href", `/evidence?evidence_id=E-1&cluster_id=${DEMO_CLUSTER_ID}`);
  expect(document.body.innerHTML).not.toContain(denied);
  expect(screen.getByText("反证").parentElement).not.toHaveTextContent("Legacy reading");
  expect(screen.getByText("反证").parentElement).toHaveTextContent("E-1");
});
