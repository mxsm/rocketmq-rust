import { render, screen } from "@testing-library/react";
import { vi } from "vitest";

import { forecastSnapshotRows, gateSnapshot } from "@/pages/ForecastGate";
import { ForecastWorkspace } from "@/pages/ForecastPage";
import {
  forecastSummary,
  formatRunway,
} from "@/pages/forecastFormat";
import { demoClusters } from "@/data/demo";
import { demoForecastReport } from "@/data/phase2ForecastDemo";

describe("forecast workspace", () => {
  const cluster = demoClusters[0];
  const report = demoForecastReport(cluster.tenant_id, cluster.id);

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-07-27T09:00:00Z"));
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("summarizes explainable forecast and backtest results", () => {
    expect(forecastSummary(report)).toEqual({
      thresholdRisks: 0,
      clearableBacklogs: 1,
      anomalies: 1,
      mae: 0.019,
      bias: -0.004,
      coverage: 0.913,
    });
    expect(formatRunway("2026-07-27T17:00:00Z")).toBe("8 小时");
    expect(formatRunway(undefined)).toBe("未预计到达");
  });

  it("retains a warning before historical rows when the native snapshot reaches its budget", () => {
    const gate = gateSnapshot(report.backlog_etas[0].warning_gate)!;
    const history = {id:"historical", warning_gate:null, description:"x".repeat(1000)};
    const warning = {id:"current", warning_gate:{...gate, active_warning:true}, description:"x".repeat(500)};
    const rows=forecastSnapshotRows([history,warning],1200);
    expect(rows.map(row=>row.id)).toEqual(["current"]);
    expect(new TextEncoder().encode(JSON.stringify(rows)).length).toBeLessThanOrEqual(1200);
  });

  it("keeps prediction and simulation advisory-only", () => {
    render(
      <ForecastWorkspace
        busy={false}
        cluster={cluster}
        report={report}
        simulationKind="traffic_increase"
        trafficPercent="50"
        onRunSimulation={vi.fn()}
        onSimulationKindChange={vi.fn()}
        onTrafficPercentChange={vi.fn()}
      />,
    );

    expect(screen.getByText("容量与到期趋势")).toBeInTheDocument();
    expect(screen.getByText("实际回测")).toBeInTheDocument();
    expect(screen.getByText("暂停提醒 · 工作负载回测")).toBeInTheDocument();
    expect(screen.getByText("无法识别工作负载")).toBeInTheDocument();
    expect(
      screen.getByText(/execution_eligible=false/),
    ).toBeInTheDocument();
    expect(screen.queryByText("自动扩容")).not.toBeInTheDocument();
    expect(screen.queryByText("执行变更")).not.toBeInTheDocument();
  });
});
