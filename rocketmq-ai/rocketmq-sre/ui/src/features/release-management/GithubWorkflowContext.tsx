import { useEffect, useState } from "react";
import type { GithubWorkflowPage } from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { DataSurface } from "@/components/Phase1Primitives";
import { useSreData } from "@/data/SreDataContext";

type ObjectKind = GithubWorkflowPage["object_kind"];
type Case = {id: string; tenant_id: string; cluster_id: string};
type Context = {page?: GithubWorkflowPage; failed?: boolean};

export function useGithubWorkflowContext(kind: ObjectKind, object?: Case): Context {
  const {api} = useSreData();
  const {session, hasClusterScope} = useAuth();
  const id = object?.id, cluster = object?.cluster_id, tenant = object?.tenant_id;
  const allowed = !!cluster && !!session && session.tenantId === tenant && hasClusterScope(cluster);
  const key = JSON.stringify([session?.subject, tenant, cluster, kind, id, allowed]);
  const [result, setResult] = useState<Context & {key:string}>();
  useEffect(() => {
    if (!allowed || !id || !cluster) return;
    const controller = new AbortController();
    void api.getGithubWorkflowContext(kind,id,cluster,controller.signal).then(page => {
      if (!controller.signal.aborted) {
        if (page.tenant_id !== tenant || page.cluster_id !== cluster || page.object_id !== id || page.object_kind !== kind) {
          setResult({key,failed:true});
        } else setResult({key,page});
      }
    }).catch(() => {if (!controller.signal.aborted) setResult({key,failed:true});});
    return () => controller.abort();
  }, [allowed,api,cluster,id,key,kind,tenant]);
  return result?.key === key ? result : {};
}

export function workflowSnapshot(page?: GithubWorkflowPage) {
  if (!page) return null;
  return {window_start:page.window_start,window_end:page.window_end,resource_known:!!page.resource,partial:page.partial,
    runs:page.items.map(({id,run_id,run_attempt,lifecycle,conclusion,source_at,received_at}) =>
      ({id,run_id,run_attempt,lifecycle,conclusion,source_at,received_at}))};
}

export function GithubWorkflowPanel({context}: {context: Context}) {
  const {page,failed} = context;
  return <DataSurface title="GitHub Actions 工作流" description="同一资源在事件时间窗口内的 CI 观测。">
    {!page ? <p>{failed ? "工作流观测暂不可用。" : "正在读取工作流观测…"}</p> :
      !page.resource ? <p>事件缺少可匹配的资源。</p> :
      !page.items.length ? <p>此时间窗口内没有匹配的工作流记录。</p> :
      <div className="integration-delivery-table" role="table" aria-label="GitHub Actions 工作流">
        {page.items.map(row => <div className="integration-delivery-row" role="row" key={row.id}>
          <div><a href={`https://github.com/${row.repository}/actions/runs/${encodeURIComponent(row.run_id)}/attempts/${row.run_attempt}`}
            target="_blank" rel="noreferrer">{row.repository} #{row.run_id}</a><span>{row.workflow_path}</span></div>
          <span>{row.environment}</span><span>{row.lifecycle} · {row.conclusion ?? "未知"}</span>
          <span>第 {row.run_attempt} 次</span><time dateTime={row.source_at}>{new Date(row.source_at).toLocaleString()}</time><code>{row.head_sha.slice(0,8)}</code>
        </div>)}
      </div>}
    {page?.partial && <p>还有更早的匹配记录。</p>}
  </DataSurface>;
}
