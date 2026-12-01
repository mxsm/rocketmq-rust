import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import type { ComponentType } from "react";
import { createBrowserRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { ChangeManagementApi } from "@/api/changeManagementClient";
import type { ReleaseManagementApi } from "@/api/releaseManagementClient";
import type { ActionPlanView, AuditPage, QuarantinePage } from "@/api/types";
import { WorkspaceScopeProvider } from "@/context/WorkspaceScopeContext";
import { demoClusters } from "@/data/demo";
import { DEMO_CLUSTER_ID as cluster, DEMO_TENANT_ID as tenant } from "@/data/phase1Demo";
import { createMockChangeManagementApi } from "@/data/phase3ChangeDemo";
import { createMockReleaseManagementApi } from "@/data/phase3ReleaseDemo";
import { observationFixture } from "@/features/executions/test-fixtures/observation";
import { actionPlanFixture, planReadinessFixture, READINESS_NOW as time } from "@/features/incidents/test-fixtures/actionReadiness";
import { ChangeCalendarPage } from "@/pages/ChangeCalendarPage";
import { ChangeScheduleDetailPage } from "@/pages/ChangeScheduleDetailPage";
import { ChangeSchedulesPage } from "@/pages/ChangeSchedulesPage";
import { ExecutionPage } from "@/pages/ExecutionObservationPage";
import { IntegrationManagementPage } from "@/pages/IntegrationManagementPage";
import { ReleaseDetailPage } from "@/pages/ReleaseDetailPage";
import { ReleaseEscortPage } from "@/pages/ReleaseEscortPage";
import { RunbooksPage } from "@/pages/RunbookPages";
import { AuditPageView, ChangeCenterPage, PlanPage, QuarantinePageView } from "@/pages/SupervisedExecutionPages";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import type { NativePageTool } from "@/webmcp/native";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";

const principal = { subject: "reader", tenantId: tenant, roles: ["operator"], clusterIds: [cluster], token: "fixture" };
const scheduleId = "33000000-0000-4000-8000-000000000001";
const releaseId = "45000000-0000-4000-8000-000000000001";
const observation = observationFixture();
const otherCluster = demoClusters[1].id;
const correlation = observation.view.binding.correlation_id;
const reads = new Map<string, NativePageTool>();
const options = { signal: new AbortController().signal };
let active = true;
let change: ChangeManagementApi;
let release: ReleaseManagementApi;
let plan: ActionPlanView;
let calls: string[];

function track<T extends object>(client: T): T {
  return new Proxy(client, { get(target, key) {
    const method = Reflect.get(target, key);
    return typeof method === "function" ? (...args: unknown[]) => {
      calls.push(String(key));
      return method.apply(target, args);
    } : method;
  } });
}

function audit(): AuditPage {
  const event: AuditPage["items"][number] = {
    id: "event", tenant_id: tenant, cluster_id: cluster, correlation_id: correlation, occurred_at: time,
    actor_role: "operator", actor_subject: "private-actor", details: { private: "private-audit-payload" },
    event_kind: "plan_created", reason_code: "private-reason", resource_id: "plan", resource_kind: "plan",
  };
  return { schema_version: "rocketmq-sre.audit-page.v1", correlation_id: correlation, partial: false, items: [
    event, { ...event, id: "other-cluster", cluster_id: otherCluster },
    { ...event, id: "other-correlation", correlation_id: "unrelated" }, { ...event, id: "other-tenant", tenant_id: "another-tenant" },
  ] };
}

function quarantines(): QuarantinePage {
  const entry: QuarantinePage["items"][number] = {
    id: "active", tenant_id: tenant, cluster_id: cluster, created_at: time, created_by: "private-actor",
    resource_key: "broker/broker-a", reason_code: "private-reason", clear_evidence_ids: [], evidence_ids: [],
  };
  return { schema_version: "rocketmq-sre.resource-quarantine-page.v1", partial: false, items: [
    entry, { ...entry, id: "clear", cleared_at: time }, { ...entry, id: "different-resource", resource_key: "broker/broker-b" },
    { ...entry, id: "other-tenant", tenant_id: "another-tenant" }, { ...entry, id: "other-cluster", cluster_id: otherCluster },
  ] };
}

const supervised = track({
  getPlan: async () => plan,
  readActionReadiness: async () => planReadinessFixture(plan),
  listPlanExecutions: async () => observation.page,
  getExecutionObservation: async () => observation.view,
  getAudit: async () => audit(),
  listQuarantines: async () => quarantines(),
});

vi.mock("@/auth/AuthContext", () => ({ useAuth: () => ({
  mode: "development", status: active ? "authenticated" : "anonymous", session: active ? principal : undefined,
  requestContext: active ? principal : undefined, hasClusterScope: (id: string) => active && principal.clusterIds.includes(id),
}) }));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ clusters: demoClusters, demoMode: false }) }));
vi.mock("@/api/changeManagementClient", () => ({ createChangeManagementApi: () => change }));
vi.mock("@/api/releaseManagementClient", () => ({ createReleaseManagementApi: () => release }));
vi.mock("@/api/supervisedClient", () => ({ createSupervisedSreApi: () => supervised }));
vi.mock("@/hooks/useWorkflowProgress", () => ({ useWorkflowProgress: () => ({ events: [], transport: "connecting" }) }));

type RouteCase = {
  name: string;
  route: string;
  page: ComponentType;
  id?: string;
  query?: string;
  expected: object;
};
const planId = actionPlanFixture().planView.plan.id;
const row = (fields: object) => expect.arrayContaining([expect.objectContaining(fields)]);
const cases: RouteCase[] = [
  { name: "list_visible_runbooks", route: "/changes/runbooks", page: RunbooksPage,
    expected: { runbooks: row({ version: "1.1.0", risk: "r2" }), comparison: { before: "1.0.0", after: "1.1.0" } } },
  { name: "list_visible_change_windows", route: "/changes/calendar", page: ChangeCalendarPage,
    expected: { windows: row({ kind: "maintenance" }) } },
  { name: "list_visible_schedules", route: "/changes/schedules", page: ChangeSchedulesPage,
    expected: { schedules: row({ id: scheduleId, status: "awaiting_manual_gate" }), preview_conflict_count: null } },
  { name: "get_schedule_summary", route: "/changes/schedules/:scheduleId", id: scheduleId, page: ChangeScheduleDetailPage,
    expected: { id: scheduleId, completed_steps: 1, waiting_for_manual_gate: true } },
  { name: "list_visible_releases", route: "/changes/releases", page: ReleaseEscortPage,
    expected: { releases: row({ id: releaseId, status: "canary_running" }) } },
  { name: "get_release_status", route: "/changes/releases/:releaseId", page: ReleaseDetailPage, id: releaseId,
    expected: { id: releaseId, status: "canary_running", readiness: { capacity_ready: true },
      verification_in_progress: false, rollback_phase: null, manual_takeover: false, final_status: null } },
  { name: "get_delivery_summary", route: "/changes/integrations", page: IntegrationManagementPage,
    expected: { deliveries: expect.arrayContaining([
      expect.objectContaining({ status: "delivered", recipient_acknowledged: null, attempt_count: 1 }),
      expect.objectContaining({ status: "retry_scheduled", recipient_acknowledged: null, attempt_count: 2 }),
    ]) } },
  { name: "get_plan_status", route: "/changes/plans/:planId", page: PlanPage, id: planId,
    expected: { id: planId, risk: "r1", critic: "unreviewed_not_required", approval: null } },
  { name: "get_execution_observation", route: "/changes/executions/:executionId", page: ExecutionPage, id: observation.view.binding.execution_id,
    expected: { business_recovery: "unknown", reconciliation: "unknown", history: "observed", steps: row({ attempt_count: 1 }) } },
  { name: "get_scoped_audit_summary", route: "/changes/audit/:correlationId", page: AuditPageView, id: correlation,
    expected: { partial: true, event_count: 1, events: [{ event_kind: "plan_created", occurred_at: time }] } },
  { name: "list_visible_quarantines", route: "/changes/quarantines", page: QuarantinePageView,
    query: "&resource_kind=broker&resource_key=broker-a",
    expected: { quarantines: [{ id: "active", state: "active", cleared_at: null }, { id: "clear", state: "cleared", cleared_at: time }] } },
];

function mount({ route, page: Page, id, query = "" }: Pick<RouteCase, "route" | "page" | "id" | "query">) {
  const path = id ? route.replace(/:[^/]+/, id) : route;
  window.history.replaceState(null, "", `${path}?cluster_id=${cluster}${query}`);
  const tree = () => <RouterProvider router={createBrowserRouter([{
    path: route, element: <OperatorPreferencesProvider><WorkspaceScopeProvider><PageToolBoundary>
      <Page />
    </PageToolBoundary></WorkspaceScopeProvider></OperatorPreferencesProvider>,
  }, { path: "/manual", element: <div>Manual destination</div> }])} />;
  const rendered = render(tree());
  return () => rendered.rerender(tree());
}

beforeEach(() => {
  calls = [];
  active = true;
  change = track(createMockChangeManagementApi(principal));
  release = track(createMockReleaseManagementApi(principal));
  plan = actionPlanFixture().planView;
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: {
    async registerTool(tool: NativePageTool, { signal }: { signal: AbortSignal }) {
      reads.set(tool.name, tool);
      signal.addEventListener("abort", () => { if (reads.get(tool.name) === tool) reads.delete(tool.name); }, { once: true });
    },
  } });
});
afterEach(() => {
  cleanup();
  reads.clear();
  vi.unstubAllGlobals();
  vi.useRealTimers();
  Reflect.deleteProperty(document, "modelContext");
});

describe("change management page tools", () => {
  it.each(cases)("reads $name from existing observations and revokes the old handle", async entry => {
    if (entry.page === ExecutionPage) {
      vi.useFakeTimers({ toFake: ["Date"] });
      vi.setSystemTime(time);
    }
    const refresh = mount(entry);
    await waitFor(() => expect([...reads.keys()]).toEqual([entry.name]));
    const tool = reads.get(entry.name)!;
    const before = [...calls];
    const value = await tool.execute({}, options);
    expect(value).toMatchObject(entry.expected);
    expect(JSON.stringify(value)).not.toMatch(/private-|"(plan_hash|precondition_hash|idempotency_key|target_id|actor_subject|steps_payload|token|details|reason|parameters|deep_link|secret_ref)"\s*:/);
    await expect(tool.execute({ approve: true }, options)).rejects.toThrow();
    expect(calls).toEqual(before);
    active = false;
    refresh();
    expect(reads.size).toBe(0);
    await expect(tool.execute({}, options)).rejects.toThrow();
  });

  it("keeps the change center's manual plan lookup without registering any tool", async () => {
    mount({ route: "/changes", page: ChangeCenterPage });
    expect(screen.getByRole("button", { name: "查看计划" })).toBeEnabled();
    await act(async () => undefined);
    expect(reads.size).toBe(0);
    expect(calls).toEqual([]);
  });

  it("reports failed attempts without a recipient receipt and discards the handle on navigation", async () => {
    const page = await release.listIntegrationDeliveries(cluster);
    release.listIntegrationDeliveries = vi.fn<ReleaseManagementApi["listIntegrationDeliveries"]>().mockResolvedValue({
      ...page, items: [{ ...page.items[0], status: "failed", delivered_at: null },
        { ...page.items[1], id: "other-tenant", tenant_id: "unrelated" }],
    });
    const notificationPage = await release.listNotificationAttempts(cluster);
    release.listNotificationAttempts = vi.fn().mockResolvedValue({
      ...notificationPage,
      items: [{delivery_id: "delivery", event_id: "event", incident_id: "incident", target_id: "private-target",
        channel: null, transport_status: "unverified", attempt_count: 1, http_status: null, observed_at: time}],
      targets: [{id: "channel", name: "private-target-name", channel: "email", enabled: false, selectable: false, last_transport: null}],
    });
    mount(cases.find(entry => entry.page === IntegrationManagementPage)!);
    await waitFor(() => expect(reads.has("get_delivery_summary")).toBe(true));
    const tool = reads.get("get_delivery_summary")!;
    const before = [...calls];
    const summary = await tool.execute({}, options);
    expect(summary).toMatchObject({
      partial: true, deliveries: [{ status: "failed", attempt_count: page.items[0].attempt_count, recipient_acknowledged: null }],
      notification_attempts: [{transport_status: "unverified", channel: null, recipient_acknowledged: null}],
      notification_targets: [{channel: "email", selectable: false, last_transport: null}],
    });
    expect(screen.getByText("历史投递未核实")).toBeVisible();
    expect(JSON.stringify(summary)).not.toContain("private-target");
    expect(calls).toEqual(before);
    act(() => {
      window.history.pushState(null, "", "/manual");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    expect(screen.getByText("Manual destination")).toBeVisible();
    expect(reads.size).toBe(0);
    await expect(tool.execute({}, options)).rejects.toThrow();
  });

  it("keeps foreign notification pages out of the desktop and the native tool", async () => {
    const notificationPage = await release.listNotificationAttempts(cluster);
    release.listNotificationAttempts = vi.fn().mockResolvedValue({...notificationPage, tenant_id: "another-tenant"});
    mount(cases.find(entry => entry.page === IntegrationManagementPage)!);
    await screen.findByText("通知记录与当前事件或集群范围不符。");
    expect(reads.has("get_delivery_summary")).toBe(false);
    expect(screen.queryByRole("table", {name: "事件通知尝试"})).not.toBeInTheDocument();
  });

  it.each([
    { matchingRevision: true, expected: "approved" },
    { matchingRevision: false, expected: null },
  ])("only reports approval belonging to the displayed plan hash ($matchingRevision)", async ({ matchingRevision, expected }) => {
    plan.latest_approval = {
      decision: "approved", approver_role: "approver", approver_subject: "private-actor", requester_subject: "private-requester",
      cluster_id: cluster, tenant_id: tenant, id: "approval", plan_id: plan.plan.id, decided_at: time,
      plan_hash: matchingRevision ? plan.plan.plan_hash : "another-revision", reason: "private-reason", expires_at: plan.plan.expires_at,
    };
    mount(cases.find(entry => entry.page === PlanPage)!);
    await waitFor(() => expect(reads.has("get_plan_status")).toBe(true));
    const before = [...calls];
    const value = await reads.get("get_plan_status")!.execute({}, options);
    expect(value).toMatchObject({ risk: plan.risk, approval: expected });
    expect(JSON.stringify(value)).not.toMatch(/private-|plan_hash/);
    expect(calls).toEqual(before);
  });

  it("keeps expired execution history while withholding facts that require a current observation", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(Date.parse(observation.view.valid_until) + 1000);
    mount(cases.find(entry => entry.page === ExecutionPage)!);
    await waitFor(() => expect(reads.has("get_execution_observation")).toBe(true));
    const snapshot = await reads.get("get_execution_observation")!.execute({}, options);
    expect(snapshot).toMatchObject({
      stale: true, observed_at: observation.view.observed_at, history: null, reconciliation: null, manual_takeover: null,
      business_recovery: null, steps: row({ effect: null, compensation: null, attempt_count: 1 }),
    });
  });
});
