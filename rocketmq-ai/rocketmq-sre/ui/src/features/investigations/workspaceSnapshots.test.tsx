import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { type ComponentType } from "react";
import { createBrowserRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import type { SreApi } from "@/api/client";
import { controlsFixture, eventPage, listFixture, resultFixture, revisionFixture, runFixture, RUN, TIME } from "@/features/investigation-runs/runTestFixtures";
import { WorkspaceScopeProvider } from "@/context/WorkspaceScopeContext";
import { demoClusters } from "@/data/demo";
import { createMockSreApi } from "@/data/mockApi";
import {
  DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Assets, phase1Conversations, phase1Incidents,
  phase1Investigations, phase1MessageJourney, phase1Topology,
} from "@/data/phase1Demo";
import { AssetsPage, TopologyPage } from "@/pages/AssetsTopologyPages";
import { MessageJourneyPage } from "@/pages/InsightsPages";
import { InvestigationWorkspacePage } from "@/pages/InvestigationWorkspacePage";
import { InvestigationsPage } from "@/pages/InvestigationsPage";
import { KnowledgePage } from "@/pages/KnowledgePage";
import { OperationsPage } from "@/pages/OperationsPage";
import { ActionItemsPage, IncidentPostmortemPage, PostmortemDetailPage } from "@/pages/PostmortemPages";
import { AskSrePage, ConversationDetailPage } from "@/pages/WorkflowPages";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import type { NativePageTool } from "@/webmcp/native";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";

const incident = phase1Incidents.items[0].incident;
const investigation = phase1Investigations.items[0].investigation;
const conversation = phase1Conversations.items[0].conversation;
const session = { subject: "reader", tenantId: DEMO_TENANT_ID, roles: ["rocketmq:diagnose"], clusterIds: [DEMO_CLUSTER_ID] };
let authenticated = true;
let api: SreApi;
let calls: string[];
let postmortemId: string;
const tools = new Map<string, NativePageTool>();
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({
    mode: "development", status: authenticated ? "authenticated" : "anonymous", session: authenticated ? session : undefined,
    hasClusterScope: (id: string) => authenticated && session.clusterIds.includes(id),
  }),
}));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ api, demoMode: true, clusters: demoClusters, loading: false }) }));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => ({ events: [], transport: "connecting" }) }));

type Case = {
  name: string;
  route: string;
  component: ComponentType;
  id?: () => string;
  expected: object;
};

const cases: Case[] = [
  { name: "get_postmortem_inputs", route: "/incidents/:incidentId/postmortem", component: IncidentPostmortemPage, id: () => incident.id,
    expected: { id: incident.id, diagnosis_revision_count: phase1Incidents.items[0].diagnosis_revisions.length } },
  { name: "get_postmortem_status", route: "/postmortems/:postmortemId", component: PostmortemDetailPage, id: () => postmortemId,
    expected: { status: "draft", revision: 1, action_item_count: 1 } },
  { name: "get_shift_handoff_summary", route: "/operations", component: OperationsPage, expected: { report: { window: "daily" } } },
  { name: "list_visible_action_items", route: "/action-items", component: ActionItemsPage, expected: { items: [{ status: "open", due_at: null }] } },
  { name: "list_visible_investigations", route: "/investigations", component: InvestigationsPage,
    expected: { items: expect.arrayContaining([expect.objectContaining({ id: investigation.id, status: investigation.status })]) } },
  { name: "get_investigation_summary", route: "/investigations/:investigationId", component: InvestigationWorkspacePage, id: () => investigation.id,
    expected: { id: investigation.id, status: investigation.status, revision_id: null, evidence_count: null } },
  { name: "list_visible_conversations", route: "/ask", component: AskSrePage,
    expected: { items: expect.arrayContaining([expect.objectContaining({ id: conversation.id, updated_at: conversation.updated_at })]) } },
  { name: "get_conversation_status", route: "/conversations/:conversationId", component: ConversationDetailPage, id: () => conversation.id,
    expected: { id: conversation.id, status: conversation.status, turn_count: 0 } },
  { name: "list_visible_assets", route: "/assets", component: AssetsPage,
    expected: { items: expect.arrayContaining([expect.objectContaining({ id: phase1Assets.items[0].id })]) } },
  { name: "get_topology_summary", route: "/topology", component: TopologyPage,
    expected: { asset_count: phase1Topology.assets.length, edge_count: phase1Topology.edges.length } },
  { name: "get_visible_message_journey", route: "/journeys", component: MessageJourneyPage,
    expected: { partial: true, hops: expect.arrayContaining([expect.objectContaining({ stage: phase1MessageJourney.hops[0].stage })]) } },
  { name: "get_knowledge_matches", route: "/knowledge", component: KnowledgePage,
    expected: { mode: "metadata", items: expect.any(Array) } },
];

function harness(test: Case, selection = "window_start=2026-07-27T00:00:00Z&window_end=2026-07-28T00:00:00Z") {
  const path = test.id ? test.route.replace(/:[^/]+/, test.id()) : test.route;
  window.history.replaceState(null, "", `${path}?cluster_id=${DEMO_CLUSTER_ID}&${selection}`);
  const router = createBrowserRouter([{ path: test.route, element:
    <OperatorPreferencesProvider><WorkspaceScopeProvider><PageToolBoundary>
      <test.component />
    </PageToolBoundary></WorkspaceScopeProvider></OperatorPreferencesProvider>,
  }]);
  return <RouterProvider router={router} />;
}

beforeAll(async () => {
  const fixture = createMockSreApi();
  postmortemId = (await fixture.createPostmortem(incident.id, { operator_notes: [] })).postmortem.id;
});
beforeEach(() => {
  calls = [];
  authenticated = true;
  const fixture = createMockSreApi();
  api = new Proxy(fixture, { get(target, key) {
    const value = Reflect.get(target, key);
    return typeof value === "function" ? (...args: unknown[]) => {
      calls.push(String(key));
      return value.apply(target, args);
    } : value;
  } });
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: {
    async registerTool(tool: NativePageTool, { signal }: { signal: AbortSignal }) {
      tools.set(tool.name, tool);
      signal.addEventListener("abort", () => { if (tools.get(tool.name) === tool) tools.delete(tool.name); }, { once: true });
    },
  } });
});
afterEach(() => {
  cleanup();
  tools.clear();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(document, "modelContext");
});

describe("saved duty, investigation and knowledge tools", () => {
  it.each(cases)("reads $name from its visible page and revokes the handle on sign-out", async test => {
    const view = render(harness(test));
    await waitFor(() => expect([...tools.keys()]).toEqual([test.name]));
    const tool = tools.get(test.name)!;
    const options = { signal: new AbortController().signal };
    const before = [...calls];
    const result = await tool.execute({}, options);
    expect(result).toMatchObject(test.expected);
    expect(JSON.stringify(result)).not.toMatch(/"(question|content_hash|summary|title|detail|attributes|correlation_id|topic|trace_fingerprint|deep_link|operator_notes|reason|answer|warnings)"\s*:/);
    await expect(tool.execute({ cluster_id: "other" }, options)).rejects.toThrow();
    expect(calls).toEqual(before);

    authenticated = false;
    view.rerender(harness(test));
    expect(tools.size).toBe(0);
    await expect(tool.execute({}, options)).rejects.toThrow();
  });

  it("drops the previous asset handle when a filter produces an empty list", async () => {
    render(harness(cases.find(test => test.component === AssetsPage)!));
    const name = "list_visible_assets";
    await waitFor(() => expect(tools.has(name)).toBe(true));
    const old = tools.get(name)!;
    fireEvent.change(screen.getByRole("searchbox"), { target: { value: "no-such-asset" } });
    const options = { signal: new AbortController().signal };
    await expect(old.execute({}, options)).rejects.toThrow();
    expect(await tools.get(name)!.execute({}, options)).toMatchObject({ items: [], has_more: false });
  });

  it("reads a run only after its selected revision passes the same owner and content checks as the screen", async () => {
    const revision = revisionFixture();
    const run = runFixture({ pack_results: [resultFixture(revision)] });
    api.listInvestigationRuns = vi.fn(async () => listFixture([run]));
    api.getInvestigationRunControls = vi.fn(async () => controlsFixture(run));
    api.getInvestigationRunEvents = vi.fn(async () => eventPage(run));
    api.getInvestigationRunRevision = vi.fn(async () => revision);
    const selection = `window_start=${TIME.start}&window_end=${TIME.end}&run_id=${RUN}&run_revision_id=${revision.id}`;
    render(harness(cases.find(test => test.component === InvestigationWorkspacePage)!, selection));
    await waitFor(() => expect(tools.has("get_investigation_summary")).toBe(true));
    const before = [...calls];
    const result = await tools.get("get_investigation_summary")!.execute({}, { signal: new AbortController().signal });
    expect(result).toMatchObject({ run_id: RUN, revision_id: revision.id, evidence_count: revision.evidence_ids.length });
    expect(calls).toEqual(before);
  });

  it("binds knowledge results to the submitted version and invalidates its handle on an unsubmitted edit", async () => {
    api.searchKnowledge = vi.fn(async input => ({
      binding: { ...input, tenant_id: DEMO_TENANT_ID }, items: [], partial: false,
      bounds: { results_truncated: false, candidate_limit: 10, scanned_candidates: 10, candidate_limit_reached: true },
      observed_at: "2026-07-27T08:00:00Z",
    }));
    const name = "get_knowledge_matches";
    render(harness(cases.find(test => test.component === KnowledgePage)!));
    await waitFor(() => expect(tools.has(name)).toBe(true));
    const options = { signal: new AbortController().signal };
    const version = screen.getByLabelText("RocketMQ 语义版本");
    fireEvent.change(screen.getByLabelText("检索内容"), { target: { value: "consumer lag" } });
    fireEvent.change(version, { target: { value: "5.3.0" } });
    fireEvent.click(screen.getByRole("button", { name: "检索" }));
    await waitFor(async () => expect(await tools.get(name)?.execute({}, options)).toMatchObject({
      mode: "search", rocketmq_version: "5.3.0", items: [], candidate_limit_reached: true, has_more: null,
    }));
    const old = tools.get(name)!;
    fireEvent.change(version, { target: { value: "5.4.0" } });
    await expect(old.execute({}, options)).rejects.toThrow();
    expect(await tools.get(name)!.execute({}, options)).toMatchObject({ mode: "metadata" });
    expect(calls.filter(call => call === "searchKnowledge")).toHaveLength(1);
  });

  it("rejects a mixed-tenant topology even when the requested cluster is authorized", async () => {
    const wrongOwner = structuredClone(phase1Topology);
    wrongOwner.edges[0].tenant_id = "different-tenant";
    api.getTopology = vi.fn(async () => wrongOwner);
    render(harness(cases.find(test => test.component === TopologyPage)!));
    await screen.findByText("组件分布");
    expect(tools.has("get_topology_summary")).toBe(false);
  });
});
