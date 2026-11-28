import {
  CheckCircle2,
  CircleDotDashed,
  Download,
  FilterX,
  Search,
  ShieldAlert,
  TriangleAlert,
  XCircle,
} from "lucide-react";
import type { ReactNode } from "react";

import { useFleetMessages } from "@/i18n/fleetMessages";
import type { EnterpriseFilters } from "@/hooks/useEnterpriseData";

import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "./ui/select";

const ALL = "__all__";

export function EnterpriseScopeBar({
  filters,
  regions,
  owners,
  searchContext,
  showHealth = true,
  onFilter,
  onReset,
  onExport,
}: {
  filters: EnterpriseFilters;
  regions: Array<{ id: string; label: string }>;
  owners: string[];
  searchContext: keyof ReturnType<typeof useFleetMessages>["search"];
  showHealth?: boolean;
  onFilter: (key: keyof EnterpriseFilters, value: string | number) => void;
  onReset: () => void;
  onExport: () => void;
}) {
  const m = useFleetMessages();
  const searchLabel = m.search[searchContext];
  return (
    <section className="enterprise-scope-bar" aria-label={m.filters}>
      <label className="enterprise-search">
        <Search aria-hidden="true" size={14} />
        <span className="sr-only">{searchLabel}</span>
        <input
          aria-label={searchLabel}
          onChange={(event) => onFilter("search", event.target.value)}
          placeholder={searchLabel}
          spellCheck={false}
          value={filters.search}
        />
      </label>
      <FilterSelect
        label={m.region}
        onChange={(value) => onFilter("region", fromSelectValue(value))}
        options={regions.map((region) => ({
          value: region.id,
          label: region.label,
        }))}
        value={toSelectValue(filters.region)}
      />
      <FilterSelect
        label={m.environment}
        onChange={(value) =>
          onFilter("environment", fromSelectValue(value))
        }
        options={[
          { value: "production", label: m.production },
          { value: "staging", label: m.staging },
          { value: "test", label: m.test },
        ]}
        value={toSelectValue(filters.environment)}
      />
      <FilterSelect
        label={m.owner}
        onChange={(value) => onFilter("owner", fromSelectValue(value))}
        options={owners.map((owner) => ({ value: owner, label: owner }))}
        value={toSelectValue(filters.owner)}
      />
      {showHealth && (
        <FilterSelect
          label={m.health}
          onChange={(value) => onFilter("health", fromSelectValue(value))}
          options={[
            { value: "healthy", label: m.healthy },
            { value: "degraded", label: m.degraded },
            { value: "critical", label: m.critical },
            { value: "disconnected", label: m.disconnected },
          ]}
          value={toSelectValue(filters.health)}
        />
      )}
      <span className="enterprise-toolbar-spacer" />
      <Button onClick={onReset} size="sm" type="button" variant="ghost">
        <FilterX size={14} />
        {m.reset}
      </Button>
      <Button onClick={onExport} size="sm" type="button" variant="outline">
        <Download size={14} />
        {m.export}
      </Button>
    </section>
  );
}

export function EnterpriseMetric({
  label,
  value,
  detail,
  tone = "neutral",
}: {
  label: string;
  value: ReactNode;
  detail: string;
  tone?: "neutral" | "success" | "warning" | "critical";
}) {
  return (
    <article className={`enterprise-metric tone-${tone}`}>
      <span>{label}</span>
      <strong>{value}</strong>
      <small>{detail}</small>
    </article>
  );
}

export function EnterpriseStatus({
  value,
  label,
}: {
  value: string;
  label?: string;
}) {
  const normalized = value.toLowerCase();
  const tone = statusTone(normalized);
  const Icon =
    tone === "success"
      ? CheckCircle2
      : tone === "critical"
        ? XCircle
        : tone === "warning"
          ? TriangleAlert
          : CircleDotDashed;
  return (
    <Badge className={`enterprise-status tone-${tone}`} variant="outline">
      <Icon aria-hidden="true" size={12} />
      {label ?? normalized.replaceAll("_", " ")}
    </Badge>
  );
}

export function EnterprisePageFooter({
  page,
  pageSize,
  total,
  onPage,
}: {
  page: number;
  pageSize: number;
  total: number;
  onPage: (page: number) => void;
}) {
  const m = useFleetMessages();
  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  const safePage = Math.min(page, totalPages);
  return (
    <footer className="enterprise-pagination">
      <span>
        {m.page(safePage, totalPages, total)}
      </span>
      <div>
        <Button
          disabled={safePage <= 1}
          onClick={() => onPage(safePage - 1)}
          size="sm"
          type="button"
          variant="outline"
        >
          {m.previous}
        </Button>
        <Button
          disabled={safePage >= totalPages}
          onClick={() => onPage(safePage + 1)}
          size="sm"
          type="button"
          variant="outline"
        >
          {m.next}
        </Button>
      </div>
    </footer>
  );
}

export function EnterpriseBoundary({
  children,
}: {
  children: ReactNode;
}) {
  const m = useFleetMessages();
  return (
    <aside className="enterprise-boundary">
      <ShieldAlert aria-hidden="true" size={17} />
      <div>
        <strong>{m.permissions}</strong>
        <span>{children}</span>
      </div>
    </aside>
  );
}

function FilterSelect({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: string;
  options: Array<{ value: string; label: string }>;
  onChange: (value: string) => void;
}) {
  const m = useFleetMessages();
  return (
    <Select onValueChange={onChange} value={value}>
      <SelectTrigger aria-label={label} className="enterprise-filter-select">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        <SelectItem value={ALL}>{label} · {m.all}</SelectItem>
        {options.map((option) => (
          <SelectItem key={option.value} value={option.value}>
            {option.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

function statusTone(value: string) {
  if (
    ["healthy", "active", "completed", "resolved", "done", "compliant"].includes(
      value,
    )
  ) {
    return "success";
  }
  if (
    [
      "critical",
      "failed",
      "blocked",
      "quarantined",
      "disconnected",
    ].includes(value)
  ) {
    return "critical";
  }
  if (
    [
      "degraded",
      "read_only_degraded",
      "warning",
      "error",
      "running",
      "open",
      "in_progress",
      "awaiting_manual_confirmation",
    ].includes(value)
  ) {
    return "warning";
  }
  return "neutral";
}

function toSelectValue(value: string) {
  return value.length === 0 ? ALL : value;
}

function fromSelectValue(value: string) {
  return value === ALL ? "" : value;
}
