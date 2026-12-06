import { useCallback, type ReactNode } from "react";
import { ApiError } from "@/api/client";
import type { Incident, NameserverRouteHistory } from "@/api/types";
import { DataSurface } from "@/components/Phase1Primitives";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { absoluteTimeKey } from "@/context/workspaceScope";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

type Point = NameserverRouteHistory["points"][number];
const states = {
  equal: ["历史样本一致", "Historical samples agree"],
  stable_difference: ["持续路由差异", "Stable route difference"],
  transient_change: ["窗口内路由发生变化", "Route changed within the window"],
  incomplete: ["历史证据不完整", "Historical evidence is incomplete"],
  current_only: ["仅有近期样本", "Recent sample only"],
  history_expired: ["历史窗口已过保留期", "Historical window has expired"],
  no_observations: ["窗口内没有路由观测", "No route observations in this window"],
} satisfies Record<NameserverRouteHistory["state"], string[]>;
const comparisons = {
  compared_equal: ["节点路由一致", "Peer routes agree"],
  stable_observed_difference: ["节点路由持续不同", "Peer routes differ consistently"],
  transient_change_observed: ["采样期间有变化", "Change during sampling"],
  incomparable: ["无法比较", "Incomparable"],
} satisfies Record<Point["comparison"], string[]>;

function pointDetails(point: Point, english: boolean, open: boolean) {
  const lang = Number(english);
  const unknown = english ? "Unknown" : "未知";
  return <details key={point.evidence_id} open={open}>
    <summary><time dateTime={point.observed_at}>{point.observed_at}</time> · {comparisons[point.comparison][lang]} · {point.peers.length} {english ? "peers" : "个节点"}</summary>
    <div className="table-scroll">
      <table className="phase1-table">
        <thead><tr>
          {(english ? ["NameServer", "Sample state", "Generation", "Generation published (UTC)", "Source sampled (UTC)",
            "Broker refresh range (UTC)", "Broker endpoints"] : ["NameServer", "采样状态", "代际", "代际发布时间（UTC）", "来源采样时间（UTC）",
            "Broker 刷新区间（UTC）", "Broker 端点数"]).map(label => <th scope="col" key={label}>{label}</th>)}
        </tr></thead>
        <tbody>{point.peers.map(peer => <tr key={peer.peer_id}>
          <td>{peer.peer_id}</td>
          <td>{peer.state === "unknown" ? unknown : peer.state === "observed" ? (english ? "Observed" : "已观测") : (english ? "Changed" : "发生变化")}</td>
          <td>{peer.generation ?? unknown}</td><td>{peer.published_at ?? unknown}</td><td>{peer.sampled_at ?? unknown}</td>
          <td>{peer.oldest_broker_refresh_at || peer.newest_broker_refresh_at
            ? <>{peer.oldest_broker_refresh_at ?? unknown}<br />{peer.newest_broker_refresh_at ?? unknown}</> : unknown}</td>
          <td>{peer.broker_endpoints ?? unknown}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </details>;
}

/** The surrounding incident boundary has already checked the object, tenant and selected cluster. */
export function IncidentRouteHistory({ incident, children }: {
  incident: Incident;
  children: (history?: NameserverRouteHistory) => ReactNode;
}) {
  const { api } = useSreData();
  const scope = useWorkspaceScope();
  const english = useOperatorPreferences().locale === "en-US";
  const topic = /^(?:topic|namesrv-route)\/([A-Za-z0-9_%.-]{1,255})$/u.exec(incident.resource ?? "")?.[1];
  const load = useCallback(async (signal: AbortSignal) => {
    if (!topic) return undefined;
    const { start, end } = scope.window;
    const history = await api.getNameserverRouteHistory(incident.id, { cluster_id: scope.clusterId, topic, start, end }, signal);
    if (history.tenant_id !== incident.tenant_id || history.cluster_id !== scope.clusterId ||
        history.incident_id !== incident.id || history.topic !== topic ||
        absoluteTimeKey(history.window.start) !== absoluteTimeKey(start) ||
        absoluteTimeKey(history.window.end) !== absoluteTimeKey(end)) {
      throw new Error("Mismatched route history scope");
    }
    return history;
  }, [api, incident.id, incident.tenant_id, scope, topic]);
  const resource = useAsyncResource(load);
  const history = !resource.loading && !resource.error ? resource.data : undefined;
  const error = resource.error;
  const windowRejected = error instanceof ApiError && error.status === 400;
  return <>{children(history)}{topic && <DataSurface title={english ? "NameServer route history" : "NameServer 路由历史"}
    description={`${topic} · ${scope.window.start} — ${scope.window.end}`}>
    {!history ? <p role="status">{resource.loading ? (english ? "Loading route history…" : "正在读取路由历史…") :
      windowRejected ? (english ? "Select a past window of up to seven days." : "请选择最近或过去的时间窗，长度不超过七天。") :
      (english ? "Route history is unavailable for this scope." : "当前范围的路由历史不可用。")}</p> :
      <>
        <p><strong>{states[history.state][Number(english)]}</strong> · {history.points.length} {english ? "historical samples" : "条历史样本"}</p>
        <p>{english ? "Retention (UTC)" : "数据保留范围（UTC）"} · {history.retained_from} — {history.retained_until}</p>
        {history.truncated && <p>{english ? "Only the latest 16 historical samples are shown." : "仅展示最近 16 条历史样本。"}</p>}
        {history.points.map((point, index) => pointDetails(point, english, index === history.points.length - 1))}
        {history.current && <section>
          <h3>{english ? "Latest stored sample" : "最新已存样本"}</h3>
          <p>{english ? "Shown separately from the historical comparison." : "此样本单独展示，不计入历史比较。"}</p>
          {pointDetails(history.current, english, true)}
        </section>}
      </>}
  </DataSurface>}</>;
}
