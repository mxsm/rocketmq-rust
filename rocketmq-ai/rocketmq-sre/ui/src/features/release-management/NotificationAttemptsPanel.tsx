import { useState } from "react";
import { Link } from "react-router-dom";

import type { NotificationAttemptPage } from "@/api/types";
import { Button } from "@/components/ui/button";
import { formatReleaseTime } from "./releasePresentation";

type Status = NotificationAttemptPage["items"][number]["transport_status"];
const labels: Record<Status, string> = {
  queued: "待投递", delivering: "投递中", retry_scheduled: "待重试", failed: "失败",
  receiver_accepted: "接收端已接受", unverified: "历史投递未核实",
};

export function transportLabel(status?: Status | null) {
  return status ? labels[status] : "未知";
}

export function NotificationAttemptsPanel({page, incidentId, onFilter}: {
  page?: NotificationAttemptPage;
  incidentId?: string;
  onFilter: (id?: string) => void;
}) {
  const [filter, setFilter] = useState(incidentId ?? "");
  return (
    <section id="notification-attempts" className="integration-delivery-panel">
      <header>
        <div><h2>事件通知尝试</h2><p>每次投递的传输结果。接收端接受后，值班人员的接手情况仍需单独确认。</p></div>
        <form className="change-form" onSubmit={event => {event.preventDefault(); onFilter(filter.trim() || undefined);}}>
          <label><span>事件 ID</span><input value={filter} maxLength={36} pattern="[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}" onChange={event => setFilter(event.target.value)} /></label>
          <Button variant="outline" size="sm" type="submit">筛选</Button>
        </form>
      </header>
      {page && (page.items.length ? (
        <div className="integration-delivery-table" role="table" aria-label="事件通知尝试">
          <div className="integration-delivery-head" role="row">
            <span>事件</span><span>渠道</span><span>传输结果</span><span>尝试</span><span>时间</span><span>HTTP</span>
          </div>
          {page.items.map(item => (
            <div className="integration-delivery-row" key={item.event_id ?? item.delivery_id} role="row">
              <Link to={`/incidents/${item.incident_id}`}>{item.incident_id.slice(0, 8)}</Link>
              <span>{item.channel ?? "未知"}</span><span>{transportLabel(item.transport_status)}</span>
              <span>{item.attempt_count ?? "未知"}</span><time dateTime={item.observed_at}>{formatReleaseTime(item.observed_at)}</time><span>{item.http_status ?? "—"}</span>
            </div>
          ))}
        </div>
      ) : <p>当前范围尚无通知投递记录。</p>)}
      {page?.partial && <p>仅显示最近的记录。可按事件筛选。</p>}
    </section>
  );
}
