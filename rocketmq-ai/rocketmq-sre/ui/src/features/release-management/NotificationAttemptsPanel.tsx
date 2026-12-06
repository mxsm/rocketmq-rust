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

export function NotificationAttemptsPanel({page, incidentId, onFilter, onAcknowledge, submitting}: {
  page?: NotificationAttemptPage;
  incidentId?: string;
  onFilter: (id?: string) => void;
  onAcknowledge?: (deliveryId: string) => Promise<void>;
  submitting: boolean;
}) {
  const [filter, setFilter] = useState(incidentId ?? "");
  return (
    <section id="notification-attempts" className="integration-delivery-panel">
      <header>
        <div><h2>事件通知尝试</h2><p>查看传输结果、接收端签名回执和人工接手时间。</p></div>
        <form className="change-form" onSubmit={event => {event.preventDefault(); onFilter(filter.trim() || undefined);}}>
          <label><span>事件 ID</span><input value={filter} maxLength={36} pattern="[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}" onChange={event => setFilter(event.target.value)} /></label>
          <Button variant="outline" size="sm" type="submit">筛选</Button>
        </form>
      </header>
      {page && (page.items.length ? (
        <div className="integration-delivery-table" role="table" aria-label="事件通知尝试">
          <div className="integration-delivery-head" role="row">
            <span>事件</span><span>渠道</span><span>传输与确认</span><span>尝试</span><span>时间</span><span>HTTP</span>
          </div>
          {page.items.map(item => (
            <div className="integration-delivery-row" key={item.event_id ?? item.delivery_id} role="row">
              <div><Link to={`/incidents/${item.incident_id}`}>{item.incident_id.slice(0, 8)}</Link>
                <code title={item.delivery_id}>投递 {item.delivery_id.slice(0, 8)}</code></div>
              <span>{item.channel ?? "未知"}</span><div><strong>{transportLabel(item.transport_status)}</strong>
                <span>{item.signed_received_at ? `签名回执 · ${formatReleaseTime(item.signed_received_at)}` : "尚无签名回执"}</span>
                <span>{item.human_acknowledged_at ? `已接手 · ${formatReleaseTime(item.human_acknowledged_at)}` : "尚无关联接手"}</span>
              </div>
              <span>{item.attempt_count ?? "未知"}</span><time dateTime={item.observed_at}>{formatReleaseTime(item.observed_at)}</time><div><span>{item.http_status ?? "—"}</span>
                {onAcknowledge && item.can_acknowledge && <Button size="sm" disabled={submitting} variant="outline" onClick={() => void onAcknowledge(item.delivery_id)}>接手事件</Button>}
              </div>
            </div>
          ))}
        </div>
      ) : <p>当前范围尚无通知投递记录。</p>)}
      {page?.partial && <p>仅显示最近的记录。可按事件筛选。</p>}
    </section>
  );
}
