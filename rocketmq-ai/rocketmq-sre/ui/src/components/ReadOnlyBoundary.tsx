import { ShieldCheck } from "lucide-react";

export function ReadOnlyBoundary({ compact = false }: { compact?: boolean }) {
  return (
    <p className="readonly-boundary">
      <ShieldCheck aria-hidden="true" size={16} />
      <strong>集群只读</strong>
      {!compact && <span>变更计划的审批与执行在变更中心进行。</span>}
    </p>
  );
}
