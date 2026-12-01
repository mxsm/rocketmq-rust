import { usePageSnapshot } from "@/webmcp/usePageTool";
import {
  counterLabels,
  processTelemetrySnapshot,
  type processDisplay,
} from "./processCounters";
type Display = NonNullable<ReturnType<typeof processDisplay>>;

export function ProcessCounterSummary({
  display,
  evidenceId,
}: {
  display: Display;
  evidenceId: string;
}) {
  const valid = display.kind === "summary" ? display : undefined;
  usePageSnapshot(
    "get_component_counter_summary",
    "Read the displayed authorized Proxy or broker Remoting counts, interval history and latest captured values of allowed Prometheus metrics.",
    evidenceId,
    valid
      ? {
          evidence_id: evidenceId,
          component: valid.component,
          coverage: valid.coverage,
          generation: valid.generation,
          window: valid.window,
          current: valid.current,
          history: valid.history,
          history_limited: valid.history_limited,
          ...(valid.telemetry && {
            telemetry: processTelemetrySnapshot(valid.telemetry),
          }),
        }
      : undefined,
  );
  if (!valid) return <p role="alert">组件证据与当前范围不匹配或格式无效。</p>;
  return (
    <section aria-label="组件运行计数">
      <h3>
        {valid.component === "proxy" ? "Proxy" : "Broker 出站 Remoting"} ·{" "}
        {valid.label}
      </h3>
      {valid.telemetry && (
        <section aria-label="Prometheus 指标">
          <h4>Prometheus 指标</h4>
          {valid.telemetry.map((metric) => (
            <details key={metric.metric}>
              <summary>
                {metric.metric} ·{" "}
                {metric.state === "observed"
                  ? `${metric.sample_count} 个采样值`
                  : metric.state === "empty"
                    ? "查询结果为空"
                    : metric.state === "invalid"
                      ? "指标格式或窗口不符"
                      : "采集不可用"}
                {metric.truncated && " · 已截断"}
              </summary>
              {metric.latest && (
                <p>
                  最近采样 {metric.latest.observed_at} · 序列{" "}
                  {metric.latest.series} · {metric.latest.value}
                </p>
              )}
              {metric.samples.length > 0 && (
                <div className="table-scroll">
                  <table className="phase1-table">
                    <thead>
                      <tr>
                        <th>序列</th>
                        <th>采样时间</th>
                        <th>值</th>
                      </tr>
                    </thead>
                    <tbody>
                      {metric.samples.map((row, index) => (
                        <tr key={index}>
                          <td>{row.series}</td>
                          <td>{row.observed_at}</td>
                          <td>{row.value}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </details>
          ))}
        </section>
      )}
      {valid.current && (
        <>
          <p>
            最近采集 {valid.current.observed_at} · 代际 {valid.generation}
          </p>
          <dl className="definition-grid">
            {Object.entries(valid.current.counts).map(([k, v]) => (
              <div key={k}>
                <dt>{counterLabels[k]}</dt>
                <dd>{typeof v === "boolean" ? (v ? "是" : "否") : v}</dd>
              </div>
            ))}
          </dl>
        </>
      )}
      <p>
        请求窗口 {valid.window.start} 至 {valid.window.end} · 窗内{" "}
        {valid.history.length} 个同代际样本
        {valid.history_limited ? " · 已截断" : ""}
      </p>
      {valid.history.length > 0 && valid.current && (
        <details>
          <summary>窗内历史计数</summary>
          <div style={{ overflowX: "auto" }}>
            <table>
              <thead>
                <tr>
                  <th>采集时间</th>
                  {Object.keys(valid.current.counts).map((k) => (
                    <th key={k}>{counterLabels[k]}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {valid.history.map((row) => (
                  <tr key={row.observed_at}>
                    <td>{row.observed_at}</td>
                    {Object.entries(row.counts).map(([k, v]) => (
                      <td key={k}>
                        {typeof v === "boolean" ? (v ? "是" : "否") : v}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}
    </section>
  );
}
