import { useCallback, useState, type FormEvent } from "react";
import type { ApiRequestContext } from "@/auth/AuthContext";
import {
  getMeasurementHistory,
  recordMeasurement,
  type MeasurementFact,
  type MeasurementReport,
} from "@/api/investigationMeasurements";
import { Button } from "@/components/ui/button";
import { useAsyncResource } from "@/hooks/useAsyncResource";

const unknown = "缺少观测";
const kinds = {
  useful_evidence: "首条有用证据",
  workload_sli: "工作负载 SLI",
  workload_inapplicable: "隔离诊断目标无业务负载",
  operator_time: "实际人工投入",
  provider_invoice: "实付账单总额",
  actionability: "独立行动性裁决",
};
const duration = (seconds: number | null) =>
  seconds === null ? unknown : `${(seconds / 60).toLocaleString(undefined, { maximumFractionDigits: 2 })} 分钟`;
const money = (micros: string | number | null) => (micros === null ? unknown : `${micros} 微美元`);

export function InvestigationMeasures({
  auth,
  report,
  reload,
}: {
  auth: ApiRequestContext;
  report: MeasurementReport;
  reload: () => Promise<void>;
}) {
  const [selected, setSelected] = useState("");
  const c = report.cases.find((item) => item.investigation_id === selected);
  const summary = report.summary;
  const caseId = c?.investigation_id;
  const load = useCallback(
    (signal: AbortSignal) =>
      caseId ? getMeasurementHistory(auth, report.cluster_id, caseId, signal) : Promise.resolve(undefined),
    [auth, report.cluster_id, caseId],
  );
  const history = useAsyncResource(load);
  const data =
    !history.loading &&
    !history.error &&
    history.data?.tenant_id === auth.tenantId &&
    history.data?.cluster_id === report.cluster_id &&
    history.data?.investigation_id === selected
      ? history.data
      : undefined;
  const canWrite = auth.roles.some((role) => role === "operator" || role === "finops");
  return (
    <section className="enterprise-panel" aria-label="调查实测结果">
      <h2>调查实测结果</h2>
      <p>
        按调查创建时间入组，统计当前集群的 {summary.investigations} 次调查。账单、工时和恢复时间保留各自的覆盖数。
      </p>
      <table className="enterprise-table">
        <thead>
          <tr>
            <th>指标</th>
            <th>实测值</th>
            <th>有记录的调查</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <th>首条有用证据 P50 / P90</th>
            <td>
              {duration(summary.useful_p50_seconds)} / {duration(summary.useful_p90_seconds)}
            </td>
            <td>
              {summary.useful_evidence_cases} / {summary.investigations}
            </td>
          </tr>
          <tr>
            <th>业务恢复 P50</th>
            <td>{duration(summary.recovery_p50_seconds)}</td>
            <td>
              {summary.recovered_cases} / {summary.investigations}
            </td>
          </tr>
          <tr>
            <th>人工投入合计</th>
            <td>{duration(summary.measured_operator_seconds)}</td>
            <td>
              {summary.measured_effort_cases} / {summary.investigations}
            </td>
          </tr>
          <tr>
            <th>已核对的账单合计</th>
            <td>{money(summary.observed_billed_usd_micros)}</td>
            <td>
              {summary.billed_cases} / {summary.investigations}
            </td>
          </tr>
          <tr>
            <th>每次可行动调查成本</th>
            <td>{money(summary.usd_micros_per_actionable_case)}</td>
            <td>
              可行动 {summary.actionable_cases}，已裁决 {summary.adjudicated_cases} / {summary.investigations}
            </td>
          </tr>
        </tbody>
      </table>
      {report.cases.length > 0 && (
        <label>
          查看调查记录{" "}
          <select value={selected} onChange={(event) => setSelected(event.target.value)}>
            <option value="">选择调查</option>
            {report.cases.map((row) => (
              <option key={row.investigation_id} value={row.investigation_id}>
                {row.investigation_id}
              </option>
            ))}
          </select>
        </label>
      )}
      {report.cases_truncated && <p>此处列出最近 100 次调查，指标涵盖整个所选期间。</p>}
      {c && (
        <div key={c.investigation_id}>
          {history.loading && <p role="status">正在读取来源记录</p>}
          {!!history.error && (
            <p role="alert">
              来源记录读取失败 <Button onClick={history.reload}>重试</Button>
            </p>
          )}
          {data && (
            <>
              <h3>观测来源</h3>
              {data.items.length === 0 ? (
                <p>此调查尚无实测记录。</p>
              ) : (
                <table className="enterprise-table">
                  <thead>
                    <tr>
                      <th>记录</th>
                      <th>来源编号</th>
                      <th>记录人</th>
                      <th>观测值</th>
                      <th>事实时间</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.items.map((item) => (
                      <tr key={item.id}>
                        <td>{kinds[item.fact.kind]}</td>
                        <td>{item.source_ref}</td>
                        <td>{item.recorded_by}</td>
                        <td>{describeFact(item.fact)}</td>
                        <td>{new Date(item.effective_at).toLocaleString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
              {data.truncated && <p>显示最近 100 条来源记录。</p>}
            </>
          )}
          {canWrite && (
            <MeasurementForm
              auth={auth}
              cluster={report.cluster_id}
              investigation={c.investigation_id}
              onSaved={async () => {
                await Promise.all([history.reload(), reload()]);
              }}
            />
          )}
        </div>
      )}
    </section>
  );
}

function describeFact(fact: MeasurementFact): string {
  switch (fact.kind) {
    case "useful_evidence":
      return fact.evidence_id;
    case "workload_sli":
      return `${fact.objective_ref} · ${fact.good}/${fact.total} · 目标 ${fact.target_basis_points / 100}% · ${new Date(fact.window_start).toLocaleString()} – ${new Date(fact.window_end).toLocaleString()}`;
    case "workload_inapplicable":
      return `${fact.objective_ref} · ${fact.binding.population_ref} · ${fact.binding.execution_id}`;
    case "operator_time":
      return `${new Date(fact.from).toLocaleString()} – ${new Date(fact.to).toLocaleString()}`;
    case "provider_invoice":
      return money(fact.usd_micros);
    case "actionability":
      return fact.actionable ? "可行动" : "不可行动";
  }
}

function MeasurementForm({
  auth,
  cluster,
  investigation,
  onSaved,
}: {
  auth: ApiRequestContext;
  cluster: string;
  investigation: string;
  onSaved: () => Promise<void>;
}) {
  const [kind, setKind] = useState<MeasurementFact["kind"]>("operator_time");
  const [bindExecution, setBindExecution] = useState(false);
  const [message, setMessage] = useState("");
  const [saving, setSaving] = useState(false);
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (saving) return;
    const form = event.currentTarget;
    const values = new FormData(form);
    const field = (key: string) => String(values.get(key) ?? "").trim();
    const timestamp = (key: string) => new Date(field(key)).toISOString();
    setSaving(true);
    setMessage("");
    try {
      const binding = {
        execution_id: field("execution"), plan_step_id: field("step"), population_ref: field("population"),
      };
      let fact: MeasurementFact;
      switch (kind) {
        case "useful_evidence":
          fact = { kind, evidence_id: field("evidence") };
          break;
        case "operator_time":
          fact = { kind, from: timestamp("start"), to: timestamp("end") };
          break;
        case "workload_sli":
          fact = {
            kind,
            objective_ref: field("objective"),
            ...(bindExecution ? { execution: { binding, phase: field("phase") === "baseline" ? "baseline" as const : "outcome" as const } } : {}),
            window_start: timestamp("start"),
            window_end: timestamp("end"),
            good: Number(field("good")),
            total: Number(field("total")),
            target_basis_points: Number(field("target")),
          };
          break;
        case "workload_inapplicable":
          fact = { kind, binding, objective_ref: field("objective"), reason: "isolated_diagnostic_target" };
          break;
        case "provider_invoice":
          fact = { kind, as_of: timestamp("end"), usd_micros: Number(field("amount")) };
          break;
        case "actionability":
          fact = { kind, actionable: field("decision") === "yes" };
          break;
      }
      await recordMeasurement(auth, {
        cluster_id: cluster,
        investigation_id: investigation,
        source_ref: field("source"),
        fact,
      });
      form.reset();
      setBindExecution(false);
      setKind("operator_time");
      setMessage("已记录");
      await onSaved();
    } catch {
      setMessage("记录未获确认。请核对来源编号、时间、独立审阅身份和现有记录，再使用原编号重试。");
    } finally {
      setSaving(false);
    }
  }
  return (
    <details>
      <summary>登记实测记录</summary>
      <form onSubmit={submit}>
        <label>
          记录类型{" "}
          <select
            value={kind}
            onChange={(e) => {
              setBindExecution(false);
              setKind(e.target.value as MeasurementFact["kind"]);
              setMessage("");
            }}
          >
            {Object.entries(kinds).map(([id, label]) => (
              <option key={id} value={id}>
                {label}
              </option>
            ))}
          </select>
        </label>
        <label>
          来源编号 <input name="source" required maxLength={160} placeholder="工单、观测或账单记录编号" />
        </label>
        {kind === "useful_evidence" && (
          <label>
            已关联的证据 ID <input name="evidence" required />
          </label>
        )}
        {(kind === "workload_sli" || kind === "operator_time") && (
          <label>
            开始时间 <input type="datetime-local" name="start" step="1" required />
          </label>
        )}
        {(kind === "workload_sli" || kind === "operator_time" || kind === "provider_invoice") && (
          <label>
            {kind === "provider_invoice" ? "账单对账时间" : "结束时间"}{" "}
            <input type="datetime-local" name="end" step="1" required />
          </label>
        )}
        {kind === "provider_invoice" && (
          <label>
            此调查全部实付模型费用（微美元）{" "}
            <input type="number" name="amount" min="0" max={Number.MAX_SAFE_INTEGER} required />
          </label>
        )}
        {(kind === "workload_sli" || kind === "workload_inapplicable") && (
          <label>工作负载目标编号 <input name="objective" required maxLength={160} /></label>
        )}
        {kind === "workload_sli" && (
          <label><input type="checkbox" checked={bindExecution} onChange={e => setBindExecution(e.target.checked)} />关联执行步骤</label>
        )}
        {(kind === "workload_inapplicable" || (kind === "workload_sli" && bindExecution)) && (
          <fieldset>
            <legend>执行步骤与工作负载</legend>
            <label>执行 ID <input name="execution" required maxLength={36} /></label>
            <label>计划步骤 ID <input name="step" required maxLength={36} /></label>
            <label>流量群组编号 <input name="population" required maxLength={160} /></label>
            {kind === "workload_sli" && <label>观测阶段 <select name="phase">
              <option value="baseline">执行前基线</option><option value="outcome">执行后窗口</option>
            </select></label>}
          </fieldset>
        )}
        {kind === "workload_sli" && (
          <>
            <label>
              合格请求数 <input type="number" name="good" min="0" required />
            </label>
            <label>
              总请求数 <input type="number" name="total" min="0" required />
            </label>
            <label>
              合格率目标（万分比） <input type="number" name="target" min="1" max="10000" required />
            </label>
          </>
        )}
        {kind === "actionability" && (
          <label>
            独立裁决{" "}
            <select name="decision">
              <option value="yes">可行动</option>
              <option value="no">不可行动</option>
            </select>
          </label>
        )}
        <Button type="submit" disabled={saving}>
          登记
        </Button>
        {message && <p role="status">{message}</p>}
      </form>
    </details>
  );
}
