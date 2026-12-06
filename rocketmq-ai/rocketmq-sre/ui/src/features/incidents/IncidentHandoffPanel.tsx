import { useRef, useState, type FormEvent } from "react";
import { Link } from "react-router-dom";

import { ApiError } from "@/api/client";
import type { IncidentHandoffCommand, IncidentHandoffPage, IncidentHandoffVersion } from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { DataSurface, formatTime } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useSreData } from "@/data/SreDataContext";

type Revision = NonNullable<IncidentHandoffVersion["basis"]>;

function Basis({ basis, cluster }: {basis?: Revision | null; cluster: string}) {
  if (!basis) return <p>交班时没有已保存的诊断修订。</p>;
  const search = new URLSearchParams({ cluster_id: cluster });
  if (basis.run_id) {
    search.set("run_id", basis.run_id);
    search.set("run_revision_id", basis.revision_id);
  }
  return <div>
    <p>诊断修订 <code>{basis.revision_id}</code> · {formatTime(basis.recorded_at)}
      {basis.investigation_id && <> · <Link to={`/investigations/${basis.investigation_id}?${search}`}>返回调查</Link></>}
    </p>
    {basis.evidence_ids.map(id => <p key={id}><Link to={`/evidence?cluster_id=${cluster}&evidence_id=${id}`}>证据 {id}</Link></p>)}
    {basis.evidence_partial && <p>部分证据已过期、超出范围或超过显示上限。</p>}
  </div>;
}

function localTime(value: string) {
  const date = new Date(value);
  return new Date(date.getTime() - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 16);
}

const kinds = { created: "已发起", accepted: "已接手", corrected: "已更正" };
const operatorRoles = ["diagnose", "operator", "sre-admin", "rocketmq:diagnose", "rocketmq:sre"];

export function IncidentHandoffPanel({ page, before, newerHandoffs, loading, reload, onPage }: {
  page?: IncidentHandoffPage; before?: string; loading: boolean; reload: () => Promise<void>;
  newerHandoffs?: ReadonlySet<string>; onPage: (before?: string) => void;
}) {
  const { api, demoMode } = useSreData();
  const { session } = useAuth();
  const canWrite = !demoMode && session?.roles.some(role => operatorRoles.includes(role));
  const [form, setForm] = useState<"create" | IncidentHandoffVersion>();
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const retry = useRef<{body: string; id: string} | undefined>(undefined);

  async function submit(command: IncidentHandoffCommand) {
    if (!page || busy) return;
    const body = JSON.stringify({ ...command, event_id: null });
    if (retry.current?.body !== body) retry.current = {body, id: crypto.randomUUID()};
    setBusy(true);
    setMessage("");
    try {
      await api.applyIncidentHandoff(page.incident_id, { ...command, event_id: retry.current.id });
      retry.current = undefined;
      setForm(undefined);
      setMessage("交班记录已保存。");
      if (before) onPage();
      else await reload();
    } catch (error) {
      if (error instanceof ApiError && [403, 409].includes(error.status)) {
        setForm(undefined);
        await reload();
        setMessage(error.status === 409 ? "记录已更新，请核对当前版本。" : "当前账号没有执行此操作的权限。");
      } else {
        setMessage("交班记录未确认保存，请核对输入后重试。");
      }
    } finally {
      setBusy(false);
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!page || !form) return;
    const fields = new FormData(event.currentTarget);
    const field = (name: string) => String(fields.get(name) ?? "").trim();
    const notes = { owner: field("owner"), next_check_at: new Date(field("next_check")).toISOString(),
      open_questions: field("open_questions"), ruled_out: field("ruled_out") };
    if (form === "create") {
      void submit({action: "create", event_id: "", expected_revision_id: page.current_basis?.revision_id ?? null,
        notification_target_id: field("target") || null, notes});
    } else {
      void submit({action: "correct", event_id: "", handoff_id: form.handoff_id,
        expected_version: form.version, reason: field("reason"), notes});
    }
  }

  const previous = form && form !== "create" ? form : undefined;
  return <div id="shift-handoffs"><DataSurface title="值班交接" meta={page && canWrite && !before &&
    <Button variant="outline" disabled={busy} onClick={() => setForm("create")}>发起交班</Button>}>
    {message && <p role="status">{message}</p>}
    {!page && <p>{loading ? "正在读取交班记录…" : <>交班记录暂不可用。<Button onClick={() => void reload()}>重试</Button></>}</p>}
    {page && form && canWrite && <form className="operation-form" key={previous?.event_id ?? "create"} onSubmit={save}>
      <h3>{previous ? "更正交班" : "新交班"}</h3>
      <Basis basis={previous ? previous.basis : page.current_basis} cluster={page.cluster_id}/>
      <label>接班人账号<input required name="owner" maxLength={256} defaultValue={previous?.notes.owner}
        readOnly={!!previous?.accepted_at}/></label>
      <label>下次检查时间<input required type="datetime-local" name="next_check" defaultValue={previous && localTime(previous.notes.next_check_at)}/></label>
      <label>未决问题<textarea required name="open_questions" maxLength={1024} defaultValue={previous?.notes.open_questions}/></label>
      <label>已排除的假设<textarea name="ruled_out" maxLength={1024} defaultValue={previous?.notes.ruled_out}/></label>
      {previous ? <label>更正原因<input required name="reason" maxLength={512}/></label> :
        <label>通知目标<select name="target"><option value="">仅站内交班</option>
          {page.notification_targets.map(target => <option key={target.id} value={target.id}>{target.name}</option>)}
        </select>{page.targets_truncated && <small>仅列出前 32 个可选目标。</small>}</label>}
      <Button type="submit" disabled={busy}>保存交班</Button>
      <Button type="button" variant="ghost" disabled={busy} onClick={() => setForm(undefined)}>取消</Button>
    </form>}
    {page && !page.versions.length && <p>{demoMode ? "演示数据没有持久交班记录。" : "此事件还没有交班记录。"}</p>}
    {page?.versions.map((row, index) => {
      const latest = !newerHandoffs?.has(row.handoff_id) && page.versions.findIndex(item => item.handoff_id === row.handoff_id) === index;
      return <article key={row.event_id} className="timeline-item">
        <h3>{kinds[row.kind]} · v{row.version}</h3>
        <p>{row.actor} · {formatTime(row.occurred_at)}</p>
        <p>接班人 {row.notes.owner} · 下次检查 {formatTime(row.notes.next_check_at)}</p>
        <p>未决问题 · {row.notes.open_questions}</p>
        {row.notes.ruled_out && <p>已排除 · {row.notes.ruled_out}</p>}
        {row.correction_reason && <p>更正原因 · {row.correction_reason}</p>}
        {row.accepted_by && row.accepted_at && <p>首次接手 · {row.accepted_by} · {formatTime(row.accepted_at)}</p>}
        <Basis basis={row.basis} cluster={page.cluster_id}/>
        {row.delivery_id && <p><Link to={`/changes/integrations?incident_id=${page.incident_id}#notification-attempts`}>核对通知投递 {row.delivery_id}</Link></p>}
        {latest && canWrite && <div>
          {!row.accepted_at && row.notes.owner === session?.subject && <Button disabled={busy}
            onClick={() => void submit({action:"accept", event_id:"", handoff_id:row.handoff_id, expected_version:row.version})}>确认接手</Button>}
          <Button variant="outline" disabled={busy} onClick={() => setForm(row)}>更正记录</Button>
        </div>}
      </article>;
    })}
    {before && <Button variant="outline" onClick={() => { setForm(undefined); onPage(); }}>回到最新记录</Button>}
    {page?.next_before && <Button variant="outline" onClick={() => { setForm(undefined); onPage(page.next_before ?? undefined); }}>查看更早记录</Button>}
  </DataSurface></div>;
}
