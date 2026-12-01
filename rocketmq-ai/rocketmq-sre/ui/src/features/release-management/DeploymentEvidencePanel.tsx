import type { GithubWorkflowPage } from "@/api/types";
import { DataSurface } from "@/components/Phase1Primitives";

type Evidence = GithubWorkflowPage["deployments"][number];

const assessments: Record<Evidence["assessment"], string> = {
  deployment_unverified: "缺少制品运行记录",
  other_resource: "仅在其他资源观察到制品",
  after_case_opened: "首次匹配晚于事件建档",
  different_image_observed: "事件建档前另有镜像记录",
  no_baseline: "缺少部署前基线",
  already_running: "前次观测已运行此制品",
  baseline_outside_window: "基线早于本次窗口",
  target_change_observed: "目标镜像发生变更",
};

function observationTime(time: string | null) {
  return time ? <time dateTime={time}>{new Date(time).toLocaleString()}</time> : "未知";
}

export function DeploymentEvidencePanel({ page }: { page: GithubWorkflowPage }) {
  return <DataSurface title="部署证据与对照" description="签名发布记录与 Fleet 运行镜像按资源和时间匹配。">
    {!page.deployments ? <p>服务端尚未提供部署观测。</p> : !page.deployments.length ?
      <p>当前窗口缺少带制品摘要的签名发布记录。工作流结果仍可单独查看。</p> :
      page.deployments.map(entry => <details key={entry.event_id} id={`release-source-${entry.event_id}`}>
        <summary>{assessments[entry.assessment]} · {entry.resource ?? page.resource} · {observationTime(entry.occurred_at)}</summary>
        <dl>
          <dt>发布来源</dt><dd><a href={`#release-source-${entry.event_id}`}>{entry.event_kind} · {entry.event_id}</a></dd>
          <dt>发布制品</dt><dd><code>{entry.artifact}</code></dd>
          {entry.repository && entry.run_id && <><dt>工作流</dt><dd>
            <a href={`https://github.com/${entry.repository}/actions/runs/${entry.run_id}/attempts/${entry.run_attempt}`}
              target="_blank" rel="noreferrer">{entry.repository} #{entry.run_id}</a> · <code>{entry.head_sha}</code>
          </dd></>}
          {entry.observation_id && <><dt>镜像回查</dt><dd id={`readback-${entry.event_id}`}>
            <a href={`#readback-${entry.event_id}`}>{entry.observation_id}</a> · {entry.resource} · {observationTime(entry.observed_at)}
          </dd><dt>前次镜像</dt><dd><code>{entry.previous_digest ?? "未知"}</code> · {observationTime(entry.previous_at)}</dd></>}
          <dt>健康对照</dt><dd>{entry.peer_id ? <><span>{entry.peer_resource}</span> ·
            {entry.same_rollout ? "同批次" : "相同制品，批次未核实"} · {observationTime(entry.peer_at)} · <code>{entry.peer_id}</code>
          </> : "暂无独立健康样本"}</dd>
        </dl>
      </details>)}
    {page.deployments_partial && <p>当前仅显示最近一页的发布观测。</p>}
  </DataSurface>;
}
