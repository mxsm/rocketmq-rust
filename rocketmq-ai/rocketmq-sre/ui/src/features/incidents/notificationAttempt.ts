import type { IncidentView, TimelineEvent } from "@/api/types";

type NotificationAttempt = "receiver_accepted" | "failed" | "retry_scheduled" | "unverified";

export function scopedIncidentTimeline({ incident, timeline }: IncidentView) {
  return timeline.filter((event) => event.tenant_id === incident.tenant_id &&
    event.cluster_id === incident.cluster_id && event.incident_id === incident.id);
}

export function notificationAttempt(event: TimelineEvent): NotificationAttempt | undefined {
  if (event.event_type !== "notification_delivery") return undefined;
  if (event.actor.subject !== "system:notification-outbox") return "unverified";
  const { status, channel, http_status } = event.details;
  if (status === "failed" || status === "retry_scheduled") return status;
  if (status === "delivered" && channel === "signed_webhook" &&
    typeof http_status === "number" && Number.isInteger(http_status) && http_status >= 200 && http_status < 300) {
    return "receiver_accepted";
  }
  return "unverified";
}

export function timelineSummary(event: TimelineEvent) {
  if (event.event_type === "notification_receiver_receipt" && event.actor.subject === "system:notification-receipt") return "已记录接收端签名回执";
  if (event.event_type === "incident_acknowledge" && event.details.metadata && typeof event.details.metadata === "object" &&
      "delivery_id" in event.details.metadata) return "值班人员已从通知接手事件";
  switch (notificationAttempt(event)) {
    case "receiver_accepted": return `Webhook 接收端已受理（HTTP ${event.details.http_status}）`;
    case "failed": return event.details.error_code === "channel_transport_unavailable"
      ? "通知渠道未接通，未发送" : "通知投递失败，已停止重试";
    case "retry_scheduled": return "通知等待重试";
    case "unverified": return "通知送达未核实";
    default: return event.summary;
  }
}
