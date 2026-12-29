import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import type { SreApi } from "@/api/client";
import type { FleetHealthQuality, FleetHealthReport } from "@/api/types";
import { demoCapabilities, demoClusters } from "@/data/demo";
import { demoFleetHealth, demoFleetHealthQuality } from "@/data/phase2HealthDemo";
import { ClusterCapabilityCache } from "@/data/clusterCapabilityCache";
import { OperatorPreferencesProvider } from "@/preferences/OperatorPreferences";
import { OverviewPage } from "./OverviewPage";

const state = vi.hoisted(() => ({
  api: undefined as unknown as SreApi,
  capabilityCache: undefined as unknown as ClusterCapabilityCache,
}));
vi.mock("@/data/SreDataContext", () => ({
  useSreData: () => ({
    api: state.api,
    capabilityCache: state.capabilityCache,
    clusters: demoClusters.slice(0, 2),
    loading: false,
    refresh: () => state.capabilityCache.invalidate(),
  }),
}));
vi.mock("@/features/investigations/DutyQueue", () => ({ DutyQueue: () => null }));
vi.mock("@/features/capabilities/CapabilityQualitySummary", () => ({ CapabilityQualitySummary: () => null }));
vi.mock("@/components/HealthOverview", () => ({
  FleetHealthOverview: ({ report }: { report: FleetHealthReport }) => <output data-testid="fleet">{report.observed_at}</output>,
}));

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

describe("Overview Fleet reads", () => {
  const added: string[] = [];
  beforeAll(() => {
    // jsdom lacks the pointer capture and scrolling used by Radix Select.
    for (const [name, value] of Object.entries({
      hasPointerCapture: (): boolean => false,
      setPointerCapture: (): undefined => undefined,
      releasePointerCapture: (): undefined => undefined,
      scrollIntoView: (): undefined => undefined,
    })) {
      if (!(name in HTMLElement.prototype)) {
        Object.defineProperty(HTMLElement.prototype, name, { value, configurable: true });
        added.push(name);
      }
    }
  });
  afterAll(() => added.forEach((name) => Reflect.deleteProperty(HTMLElement.prototype, name)));
  beforeEach(() => {
    state.api = {
      getClusterCapabilities: vi.fn((id: string) => Promise.resolve({
        cluster_id: id,
        digest: "current",
        protocol_version: "fixture-protocol",
        schema_version: "fixture-schema",
        mutation_supported: false,
        observed_at: "2026-11-12T10:00:00Z",
        data_sources: [],
      })),
      getFleetHealth: vi.fn(),
      getFleetHealthQuality: vi.fn().mockResolvedValue(demoFleetHealthQuality()),
    } as unknown as SreApi;
    state.capabilityCache = new ClusterCapabilityCache(state.api, demoClusters.map((cluster) => cluster.id));
  });

  it("does not refetch cluster capabilities when the Fleet response reorders rows", async () => {
    const health = deferred<FleetHealthReport>();
    vi.mocked(state.api.getFleetHealth).mockReturnValue(health.promise);
    render(<OverviewPage />, { wrapper: OperatorPreferencesProvider });
    await waitFor(() => expect(screen.getAllByText("fixture-protocol")).toHaveLength(3));
    expect(state.api.getClusterCapabilities).toHaveBeenCalledTimes(2);
    await act(async () => health.resolve(demoFleetHealth()));
    expect(screen.getByTestId("fleet")).toBeVisible();
    expect(state.api.getClusterCapabilities).toHaveBeenCalledTimes(2);
  });

  it("masks missing scores, invented observations and counts, and names the oldest known source and gap", async () => {
    const report = demoFleetHealth();
    report.clusters[0].triggered_sli_ids = ["capacity-disk-store-connection-tps-runway"];
    vi.mocked(state.api.getFleetHealth).mockResolvedValue(report);
    const quality = demoFleetHealthQuality();
    Object.assign(quality.clusters[0], {
      report_present: false, report_observed_at: null, missing_reasons: ["report_missing"],
    });
    vi.mocked(state.api.getFleetHealthQuality).mockResolvedValue(quality);
    vi.mocked(state.api.getClusterCapabilities).mockImplementation(async (id) => ({
      ...demoCapabilities[id],
      data_sources: [
        { id: "newer", availability: "queryable", freshness_ms: 60_000 },
        { id: "older", availability: "queryable", freshness_ms: 600_000 },
        { id: "disk", availability: "missing_instrumentation" },
      ],
    }));
    render(<OverviewPage />, { wrapper: OperatorPreferencesProvider });
    const row = within(await screen.findByRole("row", { name: /rmq-prod-cn/ }));
    expect(await row.findByText("缺少健康报告")).toBeVisible();
    expect(row.getByText("容量未知")).toBeVisible();
    expect(row.getByText("未观测")).toBeVisible();
    expect(row.queryByText(/未触发|healthy|存在容量风险/)).not.toBeInTheDocument();
    expect(row.getByText("10 分钟前 · 未知 1 项")).toBeVisible();
    expect(row.getByText("disk · 缺少埋点")).toBeVisible();
    expect(row.getByText("67%")).toBeVisible();
    expect(screen.getByRole("columnheader", { name: "最旧已知证据" })).toBeVisible();
  });

  it("uses only the quality projection for clear and partial risk, clearing both on a failed refresh", async () => {
    const quality = demoFleetHealthQuality();
    Object.assign(quality.clusters[0], {
      capacity_state: "risk", source_observed_at: quality.evaluated_at, missing_reasons: ["window_missing"],
    });
    Object.assign(quality.clusters[1], {
      capacity_state: "clear", source_observed_at: quality.evaluated_at, partial: false, missing_reasons: [],
    });
    vi.mocked(state.api.getFleetHealth).mockResolvedValue(demoFleetHealth());
    vi.mocked(state.api.getFleetHealthQuality).mockResolvedValueOnce(quality)
      .mockRejectedValueOnce(new Error("private diagnostic"));
    render(<OverviewPage />, { wrapper: OperatorPreferencesProvider });
    expect(await screen.findByText("存在容量风险 · 数据不全")).toBeVisible();
    expect(screen.getByText("缺少容量窗口")).toBeVisible();
    expect(screen.getByText("容量未触发")).toBeVisible();
    await userEvent.setup().click(screen.getByRole("button", { name: "刷新证据" }));
    await waitFor(() => expect(state.api.getFleetHealthQuality).toHaveBeenCalledTimes(2));
    expect(screen.getAllByText("容量未知")).toHaveLength(2);
    expect(screen.queryByText(/private diagnostic|存在容量风险|容量未触发/)).not.toBeInTheDocument();
  });

  it("shows observation times and unavailable states without retaining old rows after refresh", async () => {
    vi.mocked(state.api.getFleetHealth).mockResolvedValue(demoFleetHealth());
    render(<OverviewPage />, { wrapper: OperatorPreferencesProvider });
    await waitFor(() => expect(screen.getAllByText("fixture-protocol")).toHaveLength(3));
    expect(screen.getAllByText("观测于 2026-11-12T10:00:00Z")).toHaveLength(2);
    vi.mocked(state.api.getClusterCapabilities).mockRejectedValue(new Error("offline"));
    await userEvent.setup().click(screen.getByRole("button", { name: "刷新证据" }));
    await screen.findByText("部分集群尚无能力快照；对应字段保持“未采集”。");
    expect(screen.queryByText("fixture-protocol")).not.toBeInTheDocument();
    expect(screen.queryByText("观测于 2026-11-12T10:00:00Z")).not.toBeInTheDocument();
  });

  it("hides the old region during loading and ignores a late response even when the source ignores abort", async () => {
    const first = deferred<FleetHealthReport>();
    const second = deferred<FleetHealthReport>();
    const late = deferred<FleetHealthQuality>();
    vi.mocked(state.api.getFleetHealthQuality)
      .mockResolvedValueOnce(demoFleetHealthQuality())
      .mockReturnValueOnce(late.promise)
      .mockResolvedValueOnce(demoFleetHealthQuality());
    vi.mocked(state.api.getFleetHealth)
      .mockResolvedValueOnce(demoFleetHealth())
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    render(<OverviewPage />, { wrapper: OperatorPreferencesProvider });
    await screen.findByTestId("fleet");
    const user = userEvent.setup();
    await user.click(screen.getByRole("combobox", { name: "区域筛选" }));
    await user.click(screen.getByRole("option", { name: demoClusters[0].region }));
    expect(screen.queryByTestId("fleet")).not.toBeInTheDocument();
    await user.click(screen.getByRole("combobox", { name: "区域筛选" }));
    await user.click(screen.getByRole("option", { name: demoClusters[1].region }));
    expect(vi.mocked(state.api.getFleetHealth).mock.calls[1][1]?.aborted).toBe(true);
    expect(vi.mocked(state.api.getFleetHealthQuality).mock.calls[1][1]?.aborted).toBe(true);
    await act(async () => second.resolve({ ...demoFleetHealth(), observed_at: "2026-11-12T10:00:00Z" }));
    expect(screen.getByTestId("fleet")).toHaveTextContent("2026-11-12T10:00:00Z");
    await act(async () => first.resolve({ ...demoFleetHealth(), observed_at: "1980-01-01T00:00:00Z" }));
    await act(async () => late.resolve({ ...demoFleetHealthQuality(), clusters: [] }));
    expect(screen.getByText("缺少磁盘容量指标")).toBeVisible();
    expect(screen.getByTestId("fleet")).toHaveTextContent("2026-11-12T10:00:00Z");
    expect(screen.queryByText("1980-01-01T00:00:00Z")).not.toBeInTheDocument();
  });
});
