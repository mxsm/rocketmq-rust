import type { DutyQueueRow } from "@/api/types";
import { useIncidentInboxMessages } from "@/i18n/incidentInboxMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

const zh = {
  groups: {
    critical_unacked: "严重未接手", ack_overdue: "接手超时", resolve_overdue: "解决超时",
    unacked: "未接手", needs_evidence: "待补证调查", other: "其他活动项", history: "历史记录",
  } satisfies Record<DutyQueueRow["group"], string>,
  homeHint: "按优先级展示前 8 项。选择分组可查看同一批次的完整队列。",
  inboxHint: "按优先级、严重程度和截止时间排序。切换筛选条件会重新读取。",
  follow: "跟随最近 24 小时", fixed: "固定时间窗", allDates: "全部日期", mode: "值班时间范围",
  allHint: "全部日期 · 不受工作区时间窗限制",
  day: "按本地日期", dayHint: "截至次日零点，不含该时刻。",
  fixedHint: "按更新时间筛选当前状态，无法还原历史时刻的完整状态。",
  activeOnly: "活动项", historyOnly: "仅历史终态", coverage: "状态范围",
  overview: "全部优先项", inbox: "事件队列", moreGroups: "值班分组", group: "分组",
  carry: "跨窗", carryHint: "跨窗项为窗口开始前仍未处理的严重或超时事件。",
  allGroups: "全部分组", apply: "应用筛选", exactOwner: "输入完整负责人名称",
  paused: "已冻结本轮结果", live: "跟随服务端水位", readError: "暂时无法读取，已暂停自动更新。",
  denied: "当前身份无权查看该队列。请检查集群及权限。", loading: "正在读取值班队列…",
  updates: "有新结果，本页仍显示原快照。", latest: "查看最新首页",
  unsupported: "当前服务端不支持自动核对。请手动刷新以查看最新结果。",
  invalid: "值班筛选无效。请重新选择时间范围。", reset: "恢复默认范围",
  mismatch: "筛选条件已变化。请刷新后重新读取。", narrow: "结果已截断，请缩短时间窗或收窄筛选条件。",
  gone: "当前分组已无匹配项。请返回全部分组。",
  fallback: "服务端未提供值班快照，当前使用旧版分页。旧版筛选和计数仅适用于本页。",
  diagnosis: "诊断", revisions: "修订", diagnosisUnknown: "诊断完整性未知", completeDiagnosis: "诊断完整",
  freshnessUnknown: "证据时效未知", freshEvidence: "证据有效", coverageUnknown: "证据覆盖未知",
  coverageComplete: "证据覆盖完整", due: "截止", awaiting: "暂无匹配项",
};
const en: typeof zh = {
  groups: {
    critical_unacked: "Critical unacknowledged", ack_overdue: "Acknowledgement overdue",
    resolve_overdue: "Resolution overdue", unacked: "Unacknowledged",
    needs_evidence: "Investigations needing evidence", other: "Other active items", history: "History",
  },
  homeHint: "Top eight by priority. Select a group to open its full queue from this snapshot.",
  inboxHint: "Ordered by priority, severity and deadline. Changing filters starts a fresh read.",
  follow: "Follow last 24 hours", fixed: "Fixed window", allDates: "All dates", mode: "Duty time range",
  allHint: "All dates · Workspace time limits do not apply",
  day: "Local date", dayHint: "Ends at midnight the next day, exclusive.",
  fixedHint: "Filters current records by update time. Historical state cannot be reconstructed.",
  activeOnly: "Active", historyOnly: "Terminal history only", coverage: "Status scope",
  overview: "All priority items", inbox: "Incident queue", moreGroups: "Duty groups", group: "Group",
  carry: "Carry-over", carryHint: "Carry-over includes unresolved critical or overdue items from before the window.",
  allGroups: "All groups", apply: "Apply filters", exactOwner: "Exact owner name",
  paused: "Snapshot paused", live: "Following server time", readError: "Read unavailable. Automatic updates paused.",
  denied: "You cannot view this queue. Check your cluster access.", loading: "Reading the duty queue…",
  updates: "New results available. This page remains frozen.", latest: "View latest first page",
  unsupported: "This server cannot check a frozen page. Refresh manually for the latest results.",
  invalid: "Invalid duty filters. Select the time range again.", reset: "Reset range",
  mismatch: "Filters changed. Refresh to start a new read.", narrow: "Results truncated. Narrow the time range or filters.",
  gone: "No items remain in this group. Return to all groups.",
  fallback: "Duty snapshots are unavailable on this server. Legacy filters and counts apply only to this page.",
  diagnosis: "Diagnosis", revisions: "Revisions", diagnosisUnknown: "Diagnosis completeness unknown", completeDiagnosis: "Complete diagnosis",
  freshnessUnknown: "Evidence freshness unknown", freshEvidence: "Current evidence", coverageUnknown: "Evidence coverage unknown",
  coverageComplete: "Complete evidence coverage", due: "Due", awaiting: "No matching items",
};

export function useDutyMessages() {
  const { locale } = useOperatorPreferences();
  return { ...useIncidentInboxMessages(), ...(locale === "en-US" ? en : zh) };
}
