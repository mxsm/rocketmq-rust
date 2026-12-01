import { describe, it, expect } from "vitest";
import { processDisplay, processTelemetrySnapshot } from "./processCounters";
import type { LatencyEvidence } from "./sendLatencyPresentation";
const t = "2026-12-01T08:00:00Z";
const e: LatencyEvidence = {
  source: "runtime",
  resource: "proxy/diagnostics",
  exposure: "runtime_diagnostics",
  tenant_id: "a",
  cluster_id: "b",
  time_range: { start: t, end: t },
  observed_at: t,
};
const raw = {
  schema_version: "rocketmq.sre-component-counters.v1",
  tenant_id: "a",
  cluster_id: "b",
  component: "proxy",
  window: { ...e.time_range },
  coverage: "available",
  generation: "00000000-0000-4000-8000-000000000001",
  history_limited: true,
  current: {
    observed_at: t,
    kind: "proxy",
    receipt_handles: 0,
    prepared_transactions: 0,
    sessions: 3,
    admission_open: true,
    rpc_in_flight: 1,
    token: "foreign secret",
  },
  history: [],
};
describe("protected process counter evidence", () => {
  it("preserves distinct samples within a millisecond and rejects a window off by a nanosecond", () => {
    const fraction = (value: string) => t.replace("00Z", `00.${value}Z`);
    const window = { start: fraction("000001111"), end: fraction("000001999") };
    const rows = ["000001112", "000001113"].map((value) => ({
      ...raw.current,
      observed_at: fraction(value),
    }));
    const bound = { ...e, time_range: window };
    const content = { ...raw, window, history: rows };
    expect(processDisplay(content, bound)).toMatchObject({
      kind: "summary",
      history: [
        { observed_at: rows[0].observed_at },
        { observed_at: rows[1].observed_at },
      ],
    });
    expect(
      processDisplay(
        { ...content, window: { ...window, start: fraction("000001110") } },
        bound,
      )?.kind,
    ).toBe("invalid");
    expect(
      processDisplay(
        {
          ...content,
          history: [{ ...rows[0], observed_at: fraction("000001110") }],
        },
        bound,
      )?.kind,
    ).toBe("invalid");
  });
  it.each([false, true])(
    "keeps old and new metric observations visible without exposing labels or raw fields (with counters: %s)",
    (withProcess) => {
      const bound = {
        ...e,
        source: "prometheus",
        exposure: "prometheus_api" as const,
      };
      const up = {
        schema_version: "rocketmq.prometheus-evidence.v1",
        metric: "rocketmq_proxy_up",
        start: t,
        end: t,
        series: [
          {
            labels: { private: "private-address" },
            samples: [{ observed_at: t, value: 0, extra: "private-handle" }],
          },
        ],
      };
      const wrapper = {
        schema_version: "rocketmq.proxy-diagnostics.v1",
        observed_at: t,
        telemetry: {
          signals: {
            up,
            grpc_requests: { status: "missing" },
            unknown: "private-extension",
          },
        },
        ...(withProcess ? { process: raw } : {}),
      };
      const view = processDisplay(wrapper, bound);
      expect(view).toMatchObject({
        kind: "summary",
        coverage: withProcess ? "available" : "legacy_unreported",
        telemetry: expect.arrayContaining([
          expect.objectContaining({
            metric: "rocketmq_proxy_up",
            state: "observed",
            truncated: false,
            samples: [{ series: 1, observed_at: t, value: 0 }],
          }),
        ]),
      });
      expect(JSON.stringify(view)).not.toContain("private-");
      if (view?.kind !== "summary")
        throw new Error("expected a displayable metric");
      expect(processTelemetrySnapshot(view.telemetry)?.[0]).toEqual({
        metric: "rocketmq_proxy_up",
        state: "observed",
        sample_count: 1,
        latest: { series: 1, observed_at: t, value: 0 },
        truncated: false,
      });
      expect(
        processDisplay(
          { ...wrapper, process: { ...raw, cluster_id: "other" } },
          bound,
        )?.kind,
      ).toBe("invalid");
      const remoting = {
        schema_version: "rocketmq.remoting-diagnostics.v1",
        observed_at: t,
        telemetry: {
          rpc_latency: { ...up, metric: "rocketmq_rpc_latency", series: [] },
          requests: { status: "missing" },
        },
      };
      expect(
        processDisplay(remoting, {
          ...bound,
          resource: "remoting-diagnostics",
        }),
      ).toMatchObject({
        coverage: "legacy_unreported",
        telemetry: expect.arrayContaining([
          expect.objectContaining({
            metric: "rocketmq_rpc_latency",
            state: "empty",
          }),
          expect.objectContaining({
            metric: "rocketmq_transport_requests_total",
            state: "unavailable",
          }),
        ]),
      });
    },
  );
  it("retains only authorized metric summaries after the protected component denies access", () => {
    const denied = {
      ...raw,
      coverage: "permission_denied",
      current: undefined,
      generation: undefined,
    };
    const bound = {
      ...e,
      source: "prometheus",
      exposure: "prometheus_api" as const,
    };
    const latestTime = "2026-12-01T08:00:00.000000001Z";
    const series = Array.from({ length: 9 }, (_, i) => ({
      labels: { instance: "private-host" },
      samples: [
        { observed_at: i === 8 ? latestTime : t, value: i, token: "secret" },
      ],
    }));
    const wrapper = {
      schema_version: "rocketmq.proxy-diagnostics.v1",
      observed_at: t,
      process: denied,
      telemetry: {
        signals: {
          up: {
            schema_version: "rocketmq.prometheus-evidence.v1",
            metric: "rocketmq_proxy_up",
            start: t,
            end: t,
            series,
          },
        },
      },
    };
    const result = processDisplay(wrapper, bound);
    expect(result).toMatchObject({
      kind: "summary",
      coverage: "permission_denied",
      current: null,
      generation: null,
      history: [],
    });
    if (result?.kind !== "summary")
      throw new Error("expected authorized telemetry");
    expect(result.telemetry?.[0].samples).toHaveLength(8);
    const metrics = processTelemetrySnapshot(result.telemetry)!;
    expect(metrics[0]).toEqual({
      metric: "rocketmq_proxy_up",
      state: "observed",
      sample_count: 9,
      latest: { series: 9, observed_at: latestTime, value: 8 },
      truncated: true,
    });
    expect(metrics[1]).toMatchObject({
      state: "unavailable",
      latest: null,
      sample_count: null,
    });
    expect(JSON.stringify(metrics)).not.toMatch(
      /private-host|secret|labels|token|samples/,
    );
    expect(
      processDisplay(
        { ...wrapper, process: { ...denied, current: raw.current } },
        bound,
      )?.kind,
    ).toBe("invalid");
    expect(processDisplay(denied, e)?.kind).toBe("invalid");
  });
  it("preserves exact zero and the history bound and strips unexpected fields", () => {
    const display = processDisplay({ ...raw, history: [raw.current] }, e);
    expect(display?.kind).toBe("summary");
    if (display?.kind !== "summary") throw new Error("expected summary");
    expect(display.current?.counts.receipt_handles).toBe(0);
    expect(display.history).toHaveLength(1);
    expect(display.history_limited).toBe(true);
    expect(JSON.stringify(display)).not.toContain("foreign secret");
  });
  it("displays reported gaps without inventing a current count", () => {
    for (const coverage of ["unsupported", "unavailable", "not_configured"]) {
      const display = processDisplay(
        { ...raw, coverage, current: undefined, generation: undefined },
        e,
      );
      expect(display).toMatchObject({
        kind: "summary",
        coverage,
        current: null,
        history: [],
      });
    }
  });
  it("rejects mismatched authority, wrong field types and history outside the window", () => {
    for (const change of [
      { tenant_id: "foreign" },
      { cluster_id: "foreign" },
      { window: { start: t, end: "2026-12-01T09:00:00Z" } },
      { current: { ...raw.current, receipt_handles: "0" } },
      { history: [{ ...raw.current, observed_at: "2026-11-01T08:00:00Z" }] },
    ]) {
      expect(processDisplay({ ...raw, ...change }, e)).toEqual({
        kind: "invalid",
      });
    }
    expect(processDisplay(raw, { ...e, source: "prometheus" })).toEqual({
      kind: "invalid",
    });
    expect(
      processDisplay(raw, { ...e, resource: "other/diagnostics" }),
    ).toBeUndefined();
  });
});
