import { useCallback, useState, type FormEvent } from "react";
import { Link, useNavigate } from "react-router-dom";
import { projectWorkspaceSearch } from "@/context/workspaceScope";
import { resourceForWorkspace } from "@/features/investigation-runs/runPresentation";
import { CreateRunForm } from "@/features/investigation-runs/CreateRunForm";
import type { AnswerInvestigationPreview, InvestigationRunListPage } from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { formatTime } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";

type Props = { preview?: AnswerInvestigationPreview; loading: boolean; error: boolean; choose: (parent?: string) => void;
  parent?: string; cluster: string; tenant: string; bound: boolean; source?: string; reload: () => Promise<void> };

export function AnswerPreviewPanel({preview, loading, error, choose, parent, cluster, tenant, bound, source, reload}: Props) {
  const {api} = useSreData();
  const {session} = useAuth();
  const navigate = useNavigate();
  const [creationPage, setCreationPage] = useState<InvestigationRunListPage>();
  const [admissionError, setAdmissionError] = useState(false);
  const [reading, setReading] = useState(false);
  const openCreation = async () => {
    if (!preview?.investigation_id || !preview.window || !preview.resource || reading) return;
    setReading(true);
    setAdmissionError(false);
    try {
      const page = await api.listInvestigationRuns(preview.investigation_id,{limit:1});
      if (!page.creation.allowed || page.investigation_id !== preview.investigation_id ||
          page.cluster_id !== cluster || page.tenant_id !== tenant) throw new Error();
      setCreationPage(page);
    } catch { setAdmissionError(true); }
    finally { setReading(false); }
  };
  const runPath = (id: string) => {
    const search = new URLSearchParams({run_id: id, cluster_id: cluster});
    return `/investigations/${preview?.investigation_id}` + (preview?.window
      ? projectWorkspaceSearch(search.toString(), {clusterId: cluster, ...resourceForWorkspace(preview.resource), window: preview.window})
      : `?${search}`);
  };
  const [title,setTitle] = useState("");
  const [creating,setCreating] = useState(false);
  const [createError,setCreateError] = useState(false);
  const [cursor, setCursor] = useState<string>();
  const list = useCallback(async (signal: AbortSignal) => {
    if (bound) return {items: [], next: undefined};
    const result = await api.listInvestigations(cluster,signal,{limit:50,cursor});
    return {items: result.items.map(i => i.investigation).filter(i => i.tenant_id === tenant && i.cluster_id === cluster),
      next: result.next_cursor ?? undefined};
  }, [api,bound,cluster,tenant,cursor]);
  const parents = useAsyncResource(list);
  const canCreate = !!preview && !bound && !parent && !preview.investigation_id &&
    session?.roles.some(role => ["operator","diagnose","rocketmq:diagnose","rocketmq:sre","sre-admin"].includes(role));
  const create = async (event: FormEvent) => {
    event.preventDefault();
    if (!canCreate || creating || !title.trim()) return;
    setCreating(true);
    setCreateError(false);
    try {
      const result = await api.createInvestigation({cluster_id:cluster, title:title.trim(), resource:source, symptom_family:"operator_query"});
      if (result.investigation.tenant_id !== tenant || result.investigation.cluster_id !== cluster) throw new Error();
      await parents.reload();
      choose(result.investigation.id);
      setTitle("");
    } catch { setCreateError(true); await parents.reload(); }
    finally { setCreating(false); }
  };
  return <section className="conversation-answer-preview" aria-label="调查范围预览">
    <h4>调查范围预览</h4>
    {loading && <p>正在核对已保存的回答和证据…</p>}
    {error && <p role="alert">无法读取此回答与父调查的组合。<Button variant="ghost" onClick={() => void reload()}>重新核对</Button></p>}
    {!bound && <div>
      <label>父调查<select value={parent ?? ""} onChange={e => choose(e.target.value || undefined)}>
        <option value="">选择当前集群的调查</option>
        {parents.data?.items.map(i => <option key={i.id} value={i.id}>{i.title}</option>)}
      </select></label>
      {cursor && <Button variant="ghost" onClick={() => setCursor(undefined)}>返回首批调查</Button>}
      {parents.data?.next && <Button variant="ghost" onClick={() => setCursor(parents.data?.next)}>更多调查</Button>}
      {parents.error ? <Button variant="ghost" onClick={() => void parents.reload()}>重试读取父调查</Button> : null}
      {canCreate &&
        <form onSubmit={create}><label>新调查标题<input maxLength={512} value={title} onChange={e=>setTitle(e.target.value)} /></label>
          <Button variant="outline" type="submit" disabled={creating || !title.trim()}>创建父调查</Button></form>}
      {createError && <p role="alert">创建结果未确认，请先核对已有调查。</p>}
    </div>}
    {preview && <>
      <p>回答修订 #{preview.revision} · {preview.mode} · <code>{preview.answer_revision_id}</code></p>
      <p>资源 · {preview.resource ? preview.resource.kind + "/" + preview.resource.key : "原始记录未确定资源"}</p>
      <p>采集窗口 · {preview.window ? formatTime(preview.window.start) + " — " + formatTime(preview.window.end) :
        preview.window_state === "mixed" ? "证据的采集窗口不同，请逐项核对。" : "没有可核实的采集窗口。"}</p>
      {preview.investigation_id && <p><Link to={`/investigations/${preview.investigation_id}?cluster_id=${cluster}`}>进入父调查</Link></p>}
      {preview.investigation_id && (preview.continuation_run_id
        ? <Link to={runPath(preview.continuation_run_id)}>打开已承接的调查运行</Link>
        : preview.window && preview.resource && preview.evidence.some(item => item.state === "available") &&
          <Button variant="outline" disabled={reading} onClick={() => void openCreation()}>继续调查</Button>)}
      {admissionError && <p role="alert">无法读取创建权限或预算，请重新核对调查范围。</p>}
      {creationPage && creationPage.investigation_id === preview.investigation_id && !preview.continuation_run_id &&
        <CreateRunForm page={creationPage} answerPreview={preview} onClose={() => setCreationPage(undefined)}
          onAnswerConflict={() => {setCreationPage(undefined); void reload();}}
          onCreated={id => navigate(runPath(id))} />}
      {!preview.evidence.length && <p>此修订没有可承接的证据引用。</p>}
      {preview.evidence.map((e, index) => <p key={e.evidence_id ?? index}>
        {e.state === "available" && e.evidence_id ? <Link to={`/evidence?cluster_id=${cluster}&evidence_id=${e.evidence_id}`}>可用证据 {e.evidence_id}</Link> :
          e.state === "expired" ? <>已过期 · <code>{e.evidence_id}</code></> : "无法核实此证据引用"}
        {e.window && <> · {formatTime(e.window.start)} — {formatTime(e.window.end)}</>}
      </p>)}
      {preview.evidence_truncated && <p>仅显示前 32 项引用。</p>}
    </>}
  </section>;
}
