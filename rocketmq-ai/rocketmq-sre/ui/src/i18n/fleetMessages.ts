import type { FleetInspectionRun, FleetRegistration } from "@/api/enterpriseTypes";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

const zh = {
  title: "Fleet 全局态势",
  description: "按区域查看集群接入状态、负责人和巡检进度。",
  permissions: "操作权限",
  boundary: "此处可查看和导出集群数据。发布与变更需在变更计划中提交。",
  managed: "纳管集群",
  active: "运行中集群",
  regions: "纳管区域",
  progress: "巡检进度",
  idle: "空闲",
  noInspection: "当前无运行中的批量巡检",
  healthSummary: (degraded: number, onboarding: number) => `${degraded} 个只读降级 · ${onboarding} 个接入中`,
  activeRegions: (count: number) => `${count} 个区域已启用`,
  inspected: (done: number, total: number) => `已完成 ${done} / ${total} 个集群`,
  search: {
    fleet: "搜索集群或负责人", compliance: "搜索集群、组件或负责人",
    dr: "搜索恢复计划或演练记录", governance: "搜索治理对象", finops: "搜索成本归属维度",
  },
  filters: "查询条件", region: "区域", environment: "环境", owner: "负责人",
  health: "健康", all: "全部", reset: "重置", export: "导出 CSV",
  production: "生产", staging: "预发布", test: "测试",
  healthy: "健康", degraded: "降级", critical: "严重", disconnected: "失联",
  regionalStatus: "区域状态",
  regionDegraded: (count: number) => count ? `${count} 个集群只读降级` : "无只读降级集群",
  registry: "集群登记表", clusters: (count: number) => `${count} 个集群`,
  cluster: "集群", regionEnv: "区域 / 环境", state: "接入状态", revision: "修订版本", updated: "更新时间",
  empty: "当前筛选条件下没有集群",
  registration: {
    pending: "待接入", onboarding: "接入中", active: "运行中",
    read_only_degraded: "只读降级", offboarding: "下线中", retired: "已下线",
  } satisfies Record<FleetRegistration["state"], string>,
  inspection: {
    pending: "等待巡检", running: "巡检中", completed: "已完成",
    partially_completed: "部分完成", failed: "巡检失败", cancelled: "已取消",
  } satisfies Record<FleetInspectionRun["state"], string>,
  priorities: "优先关注的集群", priorityOrder: "优先列出只读降级和接入中的集群，最多显示六个。",
  inspections: "批量巡检", inspectionDetail: "查看各巡检任务的完成进度与资源预算。",
  concurrency: "并发上限", access: "数据访问范围",
  accessDetail: "服务端按租户、区域驻留规则和集群授权名单校验访问权限。",
  page: (page: number, pages: number, total: number) => `第 ${page} / ${pages} 页 · ${total} 条`,
  previous: "上一页", next: "下一页",
};

const en: typeof zh = {
  title: "Fleet overview",
  description: "Review cluster enrollment, owners and inspection progress by region.",
  permissions: "Permissions",
  boundary: "View and export fleet data here. Submit releases and changes through a change plan.",
  managed: "Registered clusters", active: "Active clusters", regions: "Regions",
  progress: "Inspection progress", idle: "Idle", noInspection: "No inspection running",
  healthSummary: (degraded, onboarding) => `${degraded} degraded · ${onboarding} onboarding`,
  activeRegions: (count) => `Active regions: ${count}`,
  inspected: (done, total) => `${done} / ${total} clusters inspected`,
  search: {
    fleet: "Search clusters or owners", compliance: "Search clusters, components or owners",
    dr: "Search recovery plans or drills", governance: "Search governance records", finops: "Search cost dimensions",
  },
  filters: "Filters", region: "Region", environment: "Environment", owner: "Owner",
  health: "Health", all: "All", reset: "Reset", export: "Export CSV",
  production: "Production", staging: "Staging", test: "Test",
  healthy: "Healthy", degraded: "Degraded", critical: "Critical", disconnected: "Disconnected",
  regionalStatus: "Regional status",
  regionDegraded: (count) => count ? `${count} read-only degraded` : "No read-only degradation",
  registry: "Cluster registry", clusters: (count) => `${count} ${count === 1 ? "cluster" : "clusters"}`,
  cluster: "Cluster", regionEnv: "Region / environment", state: "Enrollment", revision: "Revision", updated: "Updated",
  empty: "No clusters match these filters",
  registration: {
    pending: "Pending", onboarding: "Onboarding", active: "Active",
    read_only_degraded: "Read-only degraded", offboarding: "Offboarding", retired: "Retired",
  },
  inspection: {
    pending: "Pending", running: "Running", completed: "Completed",
    partially_completed: "Partially completed", failed: "Failed", cancelled: "Cancelled",
  },
  priorities: "Cluster watchlist", priorityOrder: "Up to six clusters, with degraded and onboarding clusters first.",
  inspections: "Bulk inspections", inspectionDetail: "Track completion and the resource budget of each inspection.",
  concurrency: "Concurrency limit", access: "Data access",
  accessDetail: "The server enforces tenant access, region residency rules and the cluster allowlist.",
  page: (page, pages, total) => `Page ${page} of ${pages} · ${total} records`,
  previous: "Previous", next: "Next",
};

export function useFleetMessages() {
  return useOperatorPreferences().locale === "en-US" ? en : zh;
}
