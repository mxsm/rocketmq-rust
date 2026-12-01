import { render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import * as enterprise from "@/api/enterprise";
import * as measures from "@/api/investigationMeasurements";
import { demoClusters } from "@/data/demo";
import { phase1Inspections } from "@/data/phase1Demo";
import { EnterpriseFleetPage } from "@/pages/EnterpriseFleetPage";
import { FinOpsCenterPage } from "@/pages/FinOpsCenterPage";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import type { NativePageTool } from "@/webmcp/native";
import { PilotPageToolBoundary as PageToolBoundary } from "@/test/PilotPageToolBoundary";
import { ClusterSnapshot, InspectionDetailSnapshot, InspectionListSnapshot } from "./ReliabilitySnapshot";

const identity = vi.hoisted(() => ({
  tenantId: "tenant", clusterIds: ["east"], roles: ["diagnose"], subject: "operator", token: "fixture",
}));
vi.mock("@/auth/AuthContext", () => ({
  useAuth: () => ({ status: "authenticated", session: identity, requestContext: identity, mode: "development" }),
}));
vi.mock("@/context/WorkspaceScopeContext", () => ({
  useWorkspaceScope: () => ({ clusterId: identity.clusterIds[0], scopeKey: "current", invalid: false }),
}));
const sourceMode = vi.hoisted(() => ({ demo: true }));
vi.mock("@/data/SreDataContext", () => ({ useSreData: () => ({ demoMode: sourceMode.demo }) }));

const register = vi.fn<(tool: NativePageTool, options: { signal: AbortSignal }) => Promise<void>>();
function mount(children: React.ReactNode) {
  return <MemoryRouter><OperatorPreferencesProvider><PageToolBoundary>{children}</PageToolBoundary></OperatorPreferencesProvider></MemoryRouter>;
}
function active(name: string) {
  return register.mock.calls.find(([tool, { signal }]) => !signal.aborted && tool.name === name)?.[0];
}
async function call(name: string) {
  await waitFor(() => expect(active(name)).toBeDefined());
  return active(name)!.execute({}, { signal: new AbortController().signal });
}
beforeEach(() => {
  sourceMode.demo = true;
  identity.tenantId = "tenant";
  identity.clusterIds = ["east"];
  identity.roles = ["diagnose"];
  register.mockReset().mockResolvedValue(undefined);
  vi.stubGlobal("isSecureContext", true);
  Object.defineProperty(document, "modelContext", { configurable: true, value: { registerTool: register } });
});
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(document, "modelContext");
});

describe("reliability and settings page snapshots", () => {
  it("filters mixed inspection pages and refuses a different object or a foreign run", async () => {
    const owned = structuredClone(phase1Inspections.items[0]);
    owned.run.tenant_id = identity.tenantId;
    owned.run.cluster_id = "east";
    const foreign = { ...owned, run: { ...owned.run, id: "private-run", cluster_id: "west" } };
    const page = { ...phase1Inspections, items: [foreign, owned] };
    const view = render(mount(<InspectionListSnapshot clusterId="east" page={page} />));
    const result = await call("list_visible_inspections");
    expect(result).toMatchObject({ partial: true, inspections: [{ id: owned.run.id }] });
    expect(JSON.stringify(result)).not.toContain("private-run");
    view.rerender(mount(<InspectionDetailSnapshot inspectionId="different" view={owned} reportAvailable={false} />));
    expect(active("get_inspection_summary")).toBeUndefined();
    view.rerender(mount(<InspectionDetailSnapshot inspectionId={foreign.run.id} view={foreign} reportAvailable={false} />));
    expect(active("get_inspection_summary")).toBeUndefined();
    view.rerender(mount(<InspectionDetailSnapshot inspectionId={owned.run.id} view={owned} reportAvailable={false} />));
    await expect(call("get_inspection_summary")).resolves.toMatchObject({ id: owned.run.id, report_available: null });
  });

  it("requires bound capability data and preserves missing health without refreshing", async () => {
    const cluster = { ...demoClusters[0], id: "east", tenant_id: identity.tenantId };
    const capability = { cluster_id: "west", digest: "private-digest", protocol_version: "1",
      schema_version: "2", mutation_supported: false as const, observed_at: "2026-07-27T00:00:00Z", data_sources: [] };
    const view = render(mount(<ClusterSnapshot cluster={cluster} capability={capability} />));
    expect(active("get_cluster_snapshot")).toBeUndefined();
    view.rerender(mount(<ClusterSnapshot cluster={cluster} capability={{ ...capability, cluster_id: "east" }} />));
    const tool = active("get_cluster_snapshot")!;
    const result = await call("get_cluster_snapshot");
    expect(result).toMatchObject({ partial: true, health: null, stale: null, read_only_confirmed: true });
    expect(JSON.stringify(result)).not.toContain("private-digest");
    identity.clusterIds = [];
    view.rerender(mount(<ClusterSnapshot cluster={cluster} capability={capability} />));
    await expect(tool.execute({}, { signal: new AbortController().signal })).rejects.toMatchObject({ name: "AbortError" });
  });

  it("returns only authorized fleet rows without reloading any source and rejects a later role change", async () => {
    const load = vi.spyOn(enterprise, "loadEnterpriseSnapshot");
    const view = render(mount(<EnterpriseFleetPage />));
    const result = await call("get_fleet_summary");
    expect(result).toMatchObject({ visible_count: 1, states: [{ cluster_id: "east" }] });
    const count = load.mock.calls.length;
    await call("get_fleet_summary");
    expect(load).toHaveBeenCalledTimes(count);
    expect(load.mock.calls[0].at(-1)).toEqual(["fleet", "inspections"]);
    identity.roles = ["finops"];
    view.rerender(mount(<EnterpriseFleetPage />));
    expect(active("get_fleet_summary")).toBeUndefined();
  });

  it("keeps FinOps accessible with its own role, preserves incomplete costs, and stays closed after a denied read", async () => {
    identity.roles = ["finops"];
    const load = vi.spyOn(enterprise, "loadEnterpriseSnapshot");
    const view = render(mount(<FinOpsCenterPage />));
    const result = await call("get_finops_summary");
    expect(result).toMatchObject({ partial: true, cost_unit: "USD micros", rows: [{ request_count: 420 }] });
    expect(load.mock.calls.map((args) => args.at(-1))).toEqual([["finops"]]);
    view.unmount();
    load.mockRejectedValueOnce(new Error("private service exception"));
    render(mount(<FinOpsCenterPage />));
    await screen.findByRole("button", { name: "重试" });
    expect(active("get_finops_summary")).toBeUndefined();
  });

  it("publishes only scoped measurement aggregates and removes them on a cluster change", async () => {
    sourceMode.demo = false;
    const snapshot = enterprise.enterpriseDemoSnapshot(identity);
    vi.spyOn(enterprise, "loadEnterpriseSnapshot").mockResolvedValue(snapshot);
    const summary = {
      investigations: 3, useful_evidence_cases: 1, useful_p50_seconds: 30, useful_p90_seconds: 30,
      recovered_cases: 0, recovery_p50_seconds: null, measured_effort_cases: 1, measured_operator_seconds: 60,
      adjudicated_cases: 2, actionable_cases: 1, actionable_cases_with_invoice: 0, billed_cases: 0,
      observed_billed_usd_micros: null, usd_micros_per_actionable_case: null, private_note: "private-observation",
    };
    const load = vi.spyOn(measures, "getMeasurementReport").mockResolvedValue({
      tenant_id: "tenant", cluster_id: "east", from: snapshot.finops.from, to: snapshot.finops.to,
      observed_at: snapshot.finops.generated_at, summary, cases: [], cases_truncated: false,
    });
    const view = render(mount(<FinOpsCenterPage />));
    await screen.findByRole("heading", { name: "调查实测结果" });
    const count = load.mock.calls.length;
    const result = await call("get_finops_summary");
    expect(result).toMatchObject({ investigation_measurements: { cluster_id: "east", useful_p50_seconds: 30,
      recovery_p50_seconds: null, measured_operator_seconds: 60, usd_micros_per_actionable_case: null } });
    expect(JSON.stringify(result)).not.toContain("private-observation");
    expect(load).toHaveBeenCalledTimes(count);
    identity.clusterIds = ["west"];
    view.rerender(mount(<FinOpsCenterPage />));
    await waitFor(() => expect(load).toHaveBeenCalledWith(expect.anything(), "west", snapshot.finops.from, snapshot.finops.to, expect.any(AbortSignal)));
    expect(await call("get_finops_summary")).toMatchObject({ investigation_measurements: null });
  });
});
