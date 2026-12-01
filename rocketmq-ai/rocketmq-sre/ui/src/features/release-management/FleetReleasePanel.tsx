import { useEffect, useState } from "react";
import type { AuthSession } from "@/auth/AuthContext";
import type { ReleaseManagementApi } from "@/api/releaseManagementClient";
import type { ClusterSummary, FleetReleasePage, FleetReleaseReport, FleetReleaseView } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { formatReleaseTime } from "./releasePresentation";

type Release = FleetReleasePage["items"][number];
type Result<T> = { key: string; data?: T; failed?: boolean };

const LIMIT = 20;
const states: Record<string, string> = {
  planned: "已计划", pending: "待检查", readiness_checking: "就绪检查中", ready: "就绪",
  ineligible: "未满足条件", canary_running: "金丝雀运行中", batch_running: "批次运行中",
  paused: "已暂停", verifying: "验证中", rolling_back: "回滚中", rolled_back: "已回滚",
  completed: "已完成", skipped: "已跳过", manual_takeover: "人工接管", failed: "失败",
};

function releaseInScope(release: Release, session: AuthSession) {
  return release.tenant_id === session.tenantId &&
    release.batches.every(batch => batch.cluster_ids.every(id => session.clusterIds.includes(id)));
}

function targetsInScope(view: FleetReleaseView | FleetReleaseReport, id: string, session: AuthSession) {
  return view.release.id === id && releaseInScope(view.release, session) &&
    view.targets.every(target => target.fleet_release_id === id && target.tenant_id === session.tenantId &&
      session.clusterIds.includes(target.cluster_id) && view.release.batches.some(batch =>
        batch.sequence === target.batch_sequence && batch.region_id === target.region_id &&
        batch.cluster_ids.includes(target.cluster_id)));
}

export function FleetReleasePanel({ api, session, clusters, refresh }: {
  api: ReleaseManagementApi; session: AuthSession; clusters: ClusterSummary[]; refresh: number;
}) {
  const [offset, setOffset] = useState(0);
  const [selection, setSelection] = useState<string>();
  const [list, setList] = useState<Result<FleetReleasePage>>();
  const [detail, setDetail] = useState<Result<FleetReleaseReport>>();
  const key = JSON.stringify([session.subject, session.tenantId, session.clusterIds, offset, refresh]);

  useEffect(() => {
    const controller = new AbortController();
    void api.listFleetReleases(offset, LIMIT, controller.signal).then(page => {
      if (controller.signal.aborted) return;
      if (page.offset !== offset || !page.items.every(release => releaseInScope(release, session))) {
        setList({ key, failed: true });
      } else setList({ key, data: page });
    }).catch(() => { if (!controller.signal.aborted) setList({ key, failed: true }); });
    return () => controller.abort();
  }, [api, key, offset, session]);
  const page = list?.key === key ? list.data : undefined;
  const selected = page?.items.find(entry => entry.id === selection) ?? page?.items[0];
  const selectedId = selected?.id;
  const detailKey = JSON.stringify([key, selectedId]);

  useEffect(() => {
    if (!selectedId) return;
    const controller = new AbortController();
    void Promise.all([api.getFleetRelease(selectedId, controller.signal), api.getFleetReleaseReport(selectedId, controller.signal)])
      .then(([view, report]) => {
        if (controller.signal.aborted) return;
        if (!targetsInScope(view, selectedId, session) || !targetsInScope(report, selectedId, session) ||
          view.release.updated_at !== report.release.updated_at) {
          setDetail({ key: detailKey, failed: true });
        } else setDetail({ key: detailKey, data: report });
      }).catch(() => { if (!controller.signal.aborted) setDetail({ key: detailKey, failed: true }); });
    return () => controller.abort();
  }, [api, detailKey, selectedId, session]);

  const report = detail?.key === detailKey ? detail.data : undefined;
  const incomplete = !!page && (page.offset > 0 || page.offset + page.items.length < page.total);
  const denied = (list?.key === key && list.failed) || (detail?.key === detailKey && detail.failed);
  const snapshot = page && !denied && (!selected || report) ? {
    partial: incomplete || !!report && (report.targets.length > 16 || report.release.batches.length > 12 ||
      report.targets.some(target => target.readiness_reason_codes.length > 4)),
    releases: page.items.map(({id, status, updated_at}) => ({id, status, updated_at})),
    selected_release_id: selectedId ?? null, generated_at: report?.generated_at ?? null,
    active_batch: report?.release.active_batch ?? null, pause_reason_code: report?.pause_event?.reason_code ?? null,
    batches: report?.release.batches.slice(0, 12).map(({sequence, region_id, canary, cluster_ids}) =>
      ({sequence, region_id, canary, target_count: cluster_ids.length})) ?? [],
    targets: report?.targets.slice(0, 16).map(target => ({cluster_id: target.cluster_id, region_id: target.region_id,
      batch: target.batch_sequence, state: target.state, canary: target.canary, regression: target.regression_detected,
      readiness_reasons: target.readiness_reason_codes.slice(0, 4)})) ?? [],
  } : undefined;
  usePageSnapshot("get_fleet_release_summary", "Read authorized Fleet releases, batches, target readiness and the selected pause reason code.", snapshot ? detailKey : undefined, snapshot);

  const clusterNames = new Map(clusters.filter(c => c.tenant_id === session.tenantId && session.clusterIds.includes(c.id))
    .map(c => [c.id, c.external_cluster_key]));
  return <section className="release-list-panel fleet-release-panel" aria-label="Fleet 跨集群发布">
    <header><h2>Fleet 发布批次</h2></header>
    {denied ? <p role="status">当前发布数据不可用。请刷新以重新核对权限和最新版本。</p> :
      !page ? <p role="status">正在读取发布列表…</p> :
        !page.items.length ? <p>当前授权范围内没有 Fleet 发布。</p> :
          <>
            <label className="fleet-release-picker">发布记录 <select value={selectedId} onChange={event => setSelection(event.target.value)}>
              {page.items.map(item => <option value={item.id} key={item.id}>{item.release_ref} · {states[item.status]}</option>)}
            </select></label>
            {report ? <>
              <h3>{report.release.release_ref} · {states[report.release.status]}</h3>
              <p>{report.release.target_version} · {report.targets.length} 个目标 · 报告于 {formatReleaseTime(report.generated_at)}</p>
              {report.release.status === "paused" && <p>暂停原因 · {report.pause_event?.operator_reason ??
                (report.pause_event?.reason_code === "fleet_release_canary_regression" ? "金丝雀出现回归" : report.pause_event?.reason_code ?? "缺少暂停事件")}</p>}
              <div className="fleet-release-batches" aria-label="Fleet 区域批次">
                {report.release.batches.map(batch => <section key={batch.sequence} aria-label={`批次 ${batch.sequence}`}>
                  <h4>批次 {batch.sequence} · {batch.canary ? "金丝雀" : "分批发布"} · 区域 {batch.region_id}
                    {report.release.active_batch === batch.sequence && " · 当前批次"}</h4>
                  <table aria-label={`批次 ${batch.sequence} 目标`}><thead><tr>
                    <th>目标集群</th><th>状态</th><th>回归</th><th>就绪原因</th><th>最近结果</th><th>观测时间</th>
                  </tr></thead><tbody>
                  {report.targets.filter(target => target.batch_sequence === batch.sequence).map(target =>
                    <tr key={target.cluster_id}>
                      <td>{clusterNames.get(target.cluster_id) ?? target.cluster_id}<small>{target.cluster_id}</small></td>
                      <td><Badge variant={target.regression_detected ? "destructive" : target.state === "ready" ? "success" : "outline"}>{states[target.state]}</Badge></td><td>{target.regression_detected ? "发现回归" : "—"}</td>
                      <td>{target.readiness_reason_codes.join("、") || "—"}</td>
                      <td>{target.sanitized_outcome ?? "—"}</td><td><time dateTime={target.updated_at}>{formatReleaseTime(target.updated_at)}</time></td>
                    </tr>)}
                  </tbody></table>
                </section>)}
              </div>
            </> : <p role="status">正在核对目标与发布报告…</p>}
          </>}
    {page && (offset > 0 || incomplete) && <div className="release-header-actions">
      <Button variant="outline" disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - LIMIT))}>上一页</Button>
      <Button variant="outline" disabled={offset + page.items.length >= page.total} onClick={() => setOffset(offset + LIMIT)}>下一页</Button>
    </div>}
  </section>;
}
