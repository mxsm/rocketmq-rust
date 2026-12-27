import type { ClusterHealthQuality, DataSourceAvailability } from "@/api/types";
import type { OperatorLocale } from "@/preferences/OperatorPreferences";

type Reason = ClusterHealthQuality["missing_reasons"][number];

const zh = {
  refresh: "刷新证据",
  capacity: "容量风险",
  unknown: "未知",
  capacityUnknown: "容量未知",
  risk: "存在容量风险",
  clear: "容量未触发",
  partial: "数据不全",
  unavailable: "容量评估不可用，请刷新证据",
  missing: "缺少集群容量评估",
  sample: "最旧容量样本",
  oldest: "最旧已知证据",
  unknownCount: (count: number) => `未知 ${count} 项`,
  age: (minutes: number) => minutes ? `${minutes} 分钟前` : "不到 1 分钟",
  noSources: "数据源未采集",
  missingAge: "未提供观测年龄",
  noGap: "无",
  noObservation: "未观测",
  gap: "关键缺失项",
  triggerCount: (count: number) => `${count} 个 SLI`,
  reasons: {
    report_missing: "缺少健康报告",
    report_invalid: "健康报告无效",
    policy_mismatch: "容量策略版本不匹配",
    capacity_missing: "缺少磁盘容量指标",
    window_missing: "缺少容量窗口",
    window_invalid: "容量窗口无效",
    window_partial: "容量窗口不完整",
    window_stale: "容量窗口已过期",
  } satisfies Record<Reason, string>,
  availability: {
    queryable: "可查询",
    existing: "仅本地可用",
    in_process_only: "仅进程内可用",
    missing_instrumentation: "缺少埋点",
    not_production_verified: "未通过生产验证",
  } satisfies Record<DataSourceAvailability, string>,
};

const en: typeof zh = {
  refresh: "Refresh evidence",
  capacity: "Capacity risk",
  unknown: "Unknown",
  capacityUnknown: "Capacity unknown",
  risk: "Capacity risk detected",
  clear: "No capacity trigger",
  partial: "Incomplete data",
  unavailable: "Capacity assessment unavailable. Refresh evidence.",
  missing: "Missing cluster capacity assessment",
  sample: "Oldest capacity sample",
  oldest: "Oldest known evidence",
  unknownCount: (count) => `${count} unknown`,
  age: (minutes) => minutes ? `${minutes} min ago` : "Less than 1 min",
  noSources: "No source data",
  missingAge: "No observation age",
  noGap: "None",
  noObservation: "No observation",
  gap: "Key gaps",
  triggerCount: (count) => `${count} triggered SLIs`,
  reasons: {
    report_missing: "No health report",
    report_invalid: "Invalid health report",
    policy_mismatch: "Capacity policy version mismatch",
    capacity_missing: "Missing disk capacity metric",
    window_missing: "Missing capacity window",
    window_invalid: "Invalid capacity window",
    window_partial: "Incomplete capacity window",
    window_stale: "Stale capacity window",
  },
  availability: {
    queryable: "Queryable",
    existing: "Local only",
    in_process_only: "In process only",
    missing_instrumentation: "Missing instrumentation",
    not_production_verified: "Unverified in production",
  },
};

export type HealthQualityMessages = typeof zh;

export function healthQualityMessages(locale: OperatorLocale) {
  return locale === "en-US" ? en : zh;
}
