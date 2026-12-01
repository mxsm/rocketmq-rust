import { absoluteTimeKey } from "@/context/workspaceScope";
import {
  persistedTimeMatches,
  type LatencyEvidence,
} from "./sendLatencyPresentation";

const proxyFields = [
  "receipt_handles",
  "prepared_transactions",
  "sessions",
  "admission_open",
  "rpc_in_flight",
] as const;
const remotingFields = [
  "pending_requests",
  "pending_bytes",
  "rejected_requests",
  "connections",
  "connecting",
  "configured_name_servers",
  "healthy_name_servers",
  "probing_name_servers",
  "open_circuits",
] as const;
export const counterLabels: Record<string, string> = {
  receipt_handles: "待确认收据",
  prepared_transactions: "预提交事务",
  sessions: "会话",
  admission_open: "接受新请求",
  rpc_in_flight: "处理中 RPC",
  pending_requests: "等待响应",
  pending_bytes: "等待响应字节",
  rejected_requests: "拒绝请求",
  connections: "连接",
  connecting: "连接中",
  configured_name_servers: "配置的 NameServer",
  healthy_name_servers: "健康 NameServer",
  probing_name_servers: "探测中 NameServer",
  open_circuits: "已熔断 NameServer",
};
const gapLabels = {
  available: "已采集",
  unsupported: "组件版本不支持",
  unavailable: "采集失败",
  permission_denied: "组件拒绝读取进程计数",
  not_configured: "未配置受保护端点",
  superseded_generation: "较早代际的延迟响应",
  legacy_unreported: "此版证据未提供进程计数",
};
type Coverage = keyof typeof gapLabels;
const obj = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
const instant = (s: unknown): string | undefined =>
  typeof s === "string" &&
  /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)$/u.test(s)
    ? absoluteTimeKey(s)
    : undefined;
const proxyMetrics = {
  up: "rocketmq_proxy_up",
  active_connections: "rocketmq_proxy_active_connections",
  grpc_requests: "rocketmq_proxy_grpc_requests_total",
  grpc_errors: "rocketmq_proxy_grpc_errors_total",
  grpc_request_latency: "rocketmq_proxy_grpc_request_latency",
};
const remotingMetrics = {
  requests: "rocketmq_transport_requests_total",
  request_latency: "rocketmq_transport_request_latency",
  network_bytes: "rocketmq_transport_network_bytes",
  rpc_latency: "rocketmq_rpc_latency",
};
type MetricSample = { series: number; observed_at: string; value: number };
type MetricDisplay = {
  metric: string;
  state: "observed" | "empty" | "unavailable" | "invalid";
  truncated: boolean;
  sample_count: number | null;
  latest: MetricSample | null;
  samples: MetricSample[];
};
/** Only observed values, their timestamps and a response-local series index enter the native tool. */
export function processTelemetrySnapshot(metrics?: MetricDisplay[]) {
  return metrics?.map(({ metric, state, sample_count, latest, truncated }) => ({
    metric,
    state,
    sample_count,
    latest,
    truncated,
  }));
}
function projectMetrics(
  raw: unknown,
  proxy: boolean,
  e: LatencyEvidence,
): MetricDisplay[] {
  const node = obj(raw);
  const signals = proxy ? obj(node?.signals) : node;
  return Object.entries(proxy ? proxyMetrics : remotingMetrics).map(
    ([name, metric]) => {
      const view: MetricDisplay = {
        metric,
        state: "unavailable",
        sample_count: null,
        latest: null,
        truncated: false,
        samples: [],
      };
      const signal = obj(signals?.[name]);
      if (!signal || signal.status === "missing") return view;
      view.state = "invalid";
      if (
        signal.schema_version !== "rocketmq.prometheus-evidence.v1" ||
        signal.metric !== metric ||
        typeof signal.start !== "string" ||
        !persistedTimeMatches(signal.start, e.time_range.start) ||
        typeof signal.end !== "string" ||
        !persistedTimeMatches(signal.end, e.time_range.end) ||
        !Array.isArray(signal.series)
      )
        return view;
      const invalid: MetricDisplay = { ...view, samples: [] };
      view.sample_count = 0;
      view.truncated = signal.series.length > 8;
      let latestTimestamp: string | undefined;
      for (const [index, entry] of signal.series.entries()) {
        const samples = obj(entry)?.samples;
        if (!Array.isArray(samples)) return invalid;
        view.truncated ||= samples.length > 16;
        for (const [position, rawSample] of samples.entries()) {
          const row = obj(rawSample);
          const observed = instant(row?.observed_at);
          if (
            !row ||
            typeof row.observed_at !== "string" ||
            !observed ||
            typeof row.value !== "number" ||
            !Number.isFinite(row.value)
          )
            return invalid;
          const sample = {
            series: index + 1,
            observed_at: row.observed_at,
            value: row.value,
          };
          view.sample_count++;
          if (!latestTimestamp || observed > latestTimestamp) {
            latestTimestamp = observed;
            view.latest = sample;
          }
          if (index < 8 && position >= samples.length - 16)
            view.samples.push(sample);
        }
      }
      view.state = view.sample_count ? "observed" : "empty";
      return view;
    },
  );
}
type Sample = { observed_at: string; counts: Record<string, number | boolean> };
function sample(value: unknown, proxy: boolean): Sample | undefined {
  const r = obj(value);
  if (
    !r ||
    instant(r.observed_at) === undefined ||
    r.kind !== (proxy ? "proxy" : "broker_remoting")
  )
    return;
  const counts: Sample["counts"] = {};
  for (const name of proxy ? proxyFields : remotingFields) {
    const v = r[name];
    if (typeof v === "boolean" && name === "admission_open") {
      counts[name] = v;
      continue;
    }
    if (
      typeof v !== "number" ||
      name === "admission_open" ||
      !Number.isSafeInteger(v) ||
      v < 0
    )
      return;
    counts[name] = v;
  }
  return { observed_at: r.observed_at as string, counts };
}
export function processDisplay(raw: unknown, e: LatencyEvidence) {
  const proxy = ["proxy/diagnostics", "proxy-diagnostics"].includes(e.resource);
  if (
    !proxy &&
    !["remoting/diagnostics", "remoting-diagnostics"].includes(e.resource)
  )
    return;
  const invalid = { kind: "invalid" as const };
  const root = obj(raw),
    wrap = e.source === "prometheus";
  const value = wrap ? obj(root?.process) : root;
  if (
    wrap &&
    (e.exposure !== "prometheus_api" ||
      typeof root?.observed_at !== "string" ||
      !persistedTimeMatches(root.observed_at, e.observed_at) ||
      root.schema_version !==
        (proxy
          ? "rocketmq.proxy-diagnostics.v1"
          : "rocketmq.remoting-diagnostics.v1"))
  )
    return invalid;
  const component = proxy ? "proxy" : "broker_remoting";
  const telemetry = wrap
    ? projectMetrics(root?.telemetry, proxy, e)
    : undefined;
  if (wrap && root && !Object.hasOwn(root, "process"))
    return {
      kind: "summary" as const,
      coverage: "legacy_unreported" as const,
      label: gapLabels.legacy_unreported,
      component,
      current: null,
      generation: null,
      history: [],
      history_limited: false,
      window: e.time_range,
      telemetry,
    };
  if (
    !value ||
    (wrap
      ? e.exposure !== "prometheus_api"
      : e.source !== "runtime" || e.exposure !== "runtime_diagnostics") ||
    value.schema_version !== "rocketmq.sre-component-counters.v1" ||
    value.tenant_id !== e.tenant_id ||
    value.cluster_id !== e.cluster_id ||
    value.component !== (proxy ? "proxy" : "broker")
  )
    return invalid;
  const window = obj(value.window),
    start = instant(window?.start),
    end = instant(window?.end);
  if (
    start === undefined ||
    end === undefined ||
    start > end ||
    start !== instant(e.time_range.start) ||
    end !== instant(e.time_range.end)
  )
    return invalid;
  const coverage = value.coverage;
  if (
    typeof coverage !== "string" ||
    coverage === "legacy_unreported" ||
    (coverage === "permission_denied" && !wrap) ||
    !Object.hasOwn(gapLabels, coverage) ||
    !Array.isArray(value.history) ||
    value.history.length > 16
  )
    return invalid;
  const current = sample(value.current, proxy),
    generation = value.generation;
  if (
    coverage === "available" &&
    (!current ||
      typeof generation !== "string" ||
      !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/iu.test(generation))
  )
    return invalid;
  if (
    coverage !== "available" &&
    (value.current != null || value.history.length || generation != null)
  )
    return invalid;
  const history: Sample[] = [];
  let previous: string | undefined;
  for (const rawSample of value.history) {
    const row = sample(rawSample, proxy);
    if (!row) return invalid;
    const t = instant(row.observed_at)!;
    if (t < start || t > end || (previous !== undefined && t <= previous))
      return invalid;
    previous = t;
    history.push(row);
  }
  return {
    kind: "summary" as const,
    coverage: coverage as Coverage,
    label: gapLabels[coverage as Coverage],
    component,
    telemetry,
    history_limited: value.history_limited === true,
    generation: typeof generation === "string" ? generation : null,
    window: { start: e.time_range.start, end: e.time_range.end },
    current: current ?? null,
    history,
  };
}
