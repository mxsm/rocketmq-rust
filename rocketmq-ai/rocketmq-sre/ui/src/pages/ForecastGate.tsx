import type { ClusterForecastReport } from "@/api/types";
import { formatDate, formatNumber, formatPercent } from "./forecastFormat";

type Gate = ClusterForecastReport["forecasts"][number]["warning_gate"];
const reasons: Record<string, string> = {
  unknown_workload: "无法识别工作负载",
  unknown_generation: "来源代际未知",
  unknown_regime: "负载状态未知",
  unsupported_interval: "采样间隔不适用",
  weekly_history_missing: "缺少上周同期样本",
  new_generation: "新代际尚无完整对照",
  source_stale: "采集已过期",
  current_window_incomplete: "当前窗口缺采",
  too_few_folds: "有效回测窗口不足",
  missing_intervals: "历史缺采过多",
  poor_interval_coverage: "预测区间覆盖不足",
  too_many_false_alarms: "误报率超限",
  insufficient_lead_evidence: "有效提前量证据不足",
  baseline_better: "基线误差更小",
  error_drift: "近期误差上升",
  signal_incomplete: "输入质量不足",
  workload_limit: "工作负载数量超限",
  workload_suspended: "工作负载未通过准入",
  aggregate_threshold: "聚合阈值缺少单负载对照",
};
const regimes = {
  off_peak: "平峰",
  peak: "突发",
  post_scale: "扩容后",
  unknown: "未知",
};
const reasonList = (keys: string[]) =>
  keys.map((k) => reasons[k] ?? "未识别原因").join("、");

export function gateSnapshot(gate: Gate) {
  if (!gate) return null;
  const digest = (s: string | null | undefined) =>
    s && /^sha256:[a-f0-9]{64}$/iu.test(s) ? s : null;
  return {
    eligible: gate.eligible,
    warning: gate.warning,
    active_warning: gate.warning && Date.parse(gate.window_end) > Date.now(),
    window_start: gate.window_start,
    window_end: gate.window_end,
    minimum_lead_seconds: gate.minimum_lead_seconds,
    horizon_seconds: gate.horizon_seconds,
    reasons: gate.reasons.filter((r) => Object.hasOwn(reasons, r)),
    truncated: gate.truncated || gate.workloads.length > 4,
    workloads: gate.workloads.slice(0, 4).map((w) => ({
      workload: digest(w.workload),
      generation: digest(w.generation),
      current_regime: w.current_regime,
      eligible: w.eligible,
      warning: w.warning,
      reasons: w.reasons.filter((r) => Object.hasOwn(reasons, r)),
      regimes: w.regimes
        .filter((r) => r.attempted)
        .slice(0, 4)
        .map((r) => ({
          regime: r.regime,
          attempted: r.attempted,
          evaluated: r.evaluated,
          model_mae: r.model_mae,
          current_rate_mae: r.current_rate_mae,
          previous_week_mae: r.previous_week_mae,
          interval_coverage: r.interval_coverage,
          false_alarms: r.false_alarms,
          false_alarm_ratio: r.false_alarm_ratio,
          abstention_rate: r.abstention_rate,
          actionable_share: r.actionable_share,
          mean_lead_seconds: r.mean_lead_seconds,
        })),
    })),
  };
}

// Leave space for both forecast families in the native tool's 16 KiB response.
export function forecastSnapshotRows<
  T extends { warning_gate: ReturnType<typeof gateSnapshot> },
>(rows: T[], budget: number) {
  const priority = (r: T) =>
    r.warning_gate?.active_warning
      ? 3
      : r.warning_gate?.workloads.length
        ? 2
        : r.warning_gate
          ? 1
          : 0;
  const selected: T[] = [];
  const encoder = new TextEncoder();
  let bytes = 2;
  for (const row of rows.sort((a, b) => priority(b) - priority(a))) {
    if (selected.length >= 25) break;
    let size = encoder.encode(JSON.stringify(row)).length + 1;
    while (
      size + bytes > budget &&
      row.warning_gate &&
      row.warning_gate.workloads.length > 1
    ) {
      row.warning_gate.workloads.pop();
      row.warning_gate.truncated = true;
      size = encoder.encode(JSON.stringify(row)).length + 1;
    }
    if (size + bytes <= budget) {
      selected.push(row);
      bytes += size;
    }
  }
  return selected;
}

export function ForecastGate({
  gate,
  backlog = false,
}: {
  gate: Gate;
  backlog?: boolean;
}) {
  if (!gate)
    return (
      <small className="forecast-inputs">历史记录缺少滚动回测，暂停提醒</small>
    );
  const expired = Date.parse(gate.window_end) <= Date.now();
  const status = expired
    ? "提醒窗口已结束"
    : gate.warning
      ? "窗口内提醒"
      : gate.eligible
        ? "窗口内无需提醒"
        : "暂停提醒";
  return (
    <details className="forecast-inputs forecast-gate">
      <summary>{status} · 工作负载回测</summary>
      <p>
        {backlog
          ? "观察窗口结束时积压是否仍未清空"
          : "观察窗口内是否首次越过阈值"}{" "}
        · {formatDate(gate.window_start)} 至 {formatDate(gate.window_end)} ·
        最短处置时间 {formatNumber(gate.minimum_lead_seconds / 3600)} 小时
      </p>
      {gate.reasons.length > 0 && <p>{reasonList(gate.reasons)}</p>}
      {gate.workloads.map((w) => (
        <div key={w.workload}>
          <strong title={w.workload}>
            工作负载 {w.workload.slice(7, 19)} · {regimes[w.current_regime]}
          </strong>
          {w.reasons.length > 0 && <p>{reasonList(w.reasons)}</p>}
          <table>
            <thead>
              <tr>
                {[
                  "负载状态",
                  "有效 / 尝试",
                  "模型 MAE",
                  "净速率 MAE",
                  "上周同期 MAE",
                  "误报率",
                  "区间覆盖",
                  "拒答率",
                  "有效提前量占比",
                  "平均提前小时",
                ].map((label) => (
                  <th key={label}>{label}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {w.regimes
                .filter((r) => r.attempted > 0)
                .map((r) => (
                  <tr key={r.regime}>
                    <th>{regimes[r.regime]}</th>
                    <td>
                      {r.evaluated} / {r.attempted}
                    </td>
                    <td>{formatNumber(r.model_mae)}</td>
                    <td>{formatNumber(r.current_rate_mae)}</td>
                    <td>{formatNumber(r.previous_week_mae)}</td>
                    <td>{formatPercent(r.false_alarm_ratio)}</td>
                    <td>{formatPercent(r.interval_coverage)}</td>
                    <td>{formatPercent(r.abstention_rate)}</td>
                    <td>{formatPercent(r.actionable_share)}</td>
                    <td>
                      {formatNumber(
                        r.mean_lead_seconds == null
                          ? null
                          : r.mean_lead_seconds / 3600,
                      )}
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
      ))}
    </details>
  );
}
