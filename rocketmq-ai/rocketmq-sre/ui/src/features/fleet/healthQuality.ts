import type {
  CapabilitySnapshot,
  ClusterHealthQuality,
  ClusterSummary,
  DataSourceStatus,
  FleetHealthQuality,
  FleetHealthReport,
} from "@/api/types";
import type { HealthQualityMessages } from "@/i18n/healthQualityMessages";

interface Capacity {
  label: string;
  reason?: string;
  observedAt?: string;
}

function validTime(value: string | null, evaluatedAt: number): value is string {
  return typeof value === "string" && Date.parse(value) <= evaluatedAt;
}

function capacity(row: ClusterHealthQuality, evaluatedAt: number, m: HealthQualityMessages): Capacity {
  const reasons = row.missing_reasons;
  const invalid = { label: m.capacityUnknown, reason: m.unavailable };
  if (!Array.isArray(reasons) || typeof row.partial !== "boolean" ||
      reasons.some((reason) => !Object.hasOwn(m.reasons, reason))) return invalid;
  if (row.report_present === false) return { label: m.capacityUnknown, reason: m.reasons.report_missing };
  const reason = reasons.map((code) => m.reasons[code]).join(" · ");
  const observedAt = validTime(row.source_observed_at, evaluatedAt) ? row.source_observed_at : undefined;
  if (row.report_present !== true || !validTime(row.report_observed_at, evaluatedAt) ||
      reasons.some((code) => ["report_missing", "report_invalid", "policy_mismatch"].includes(code))) {
    return { label: m.capacityUnknown, reason: reason || m.reasons.report_invalid };
  }
  if (row.capacity_state === "risk" && observedAt) {
    return {
      label: row.partial || reason ? `${m.risk} · ${m.partial}` : m.risk,
      reason,
      observedAt,
    };
  }
  if (row.capacity_state === "clear" && !row.partial && !reason && observedAt) {
    return { label: m.clear, observedAt };
  }
  return { label: m.capacityUnknown, reason: reason || m.unavailable, observedAt };
}

/** The score endpoint may synthesize a current timestamp and zero counts for a missing report. */
export function fleetQuality(
  clusters: ClusterSummary[],
  legacy: FleetHealthReport | undefined,
  quality: FleetHealthQuality | undefined,
  m: HealthQualityMessages,
) {
  const evaluatedAt = Date.parse(quality?.evaluated_at ?? "");
  const supported = quality?.schema_version === "rocketmq-sre.fleet-health-quality.v1" &&
    Array.isArray(quality.clusters) && Number.isFinite(evaluatedAt);
  const rows = new Map<string, ClusterHealthQuality | undefined>();
  if (supported) {
    for (const row of quality.clusters) {
      if (row?.cluster_id) rows.set(row.cluster_id, rows.has(row.cluster_id) ? undefined : row);
    }
  }
  const capacities = new Map<string, Capacity>();
  const reports = new Map<string, string>();
  for (const cluster of clusters) {
    const row = rows.get(cluster.id);
    if (!row || row.external_cluster_key !== cluster.external_cluster_key || row.region !== cluster.region) {
      capacities.set(cluster.id, { label: m.capacityUnknown, reason: supported ? m.missing : m.unavailable });
      continue;
    }
    capacities.set(cluster.id, quality?.policy_version === "rocketmq-sre.health-score.v1"
      ? capacity(row, evaluatedAt, m)
      : { label: m.capacityUnknown, reason: m.reasons.policy_mismatch });
    if (row.report_present === true && validTime(row.report_observed_at, evaluatedAt) &&
        Array.isArray(row.missing_reasons) &&
        !row.missing_reasons.some((code) => code === "report_missing" || code === "report_invalid")) {
      reports.set(cluster.id, row.report_observed_at);
    }
  }
  const health = legacy && {
    ...legacy,
    clusters: legacy.clusters.map((item) => {
      // Keep genuine legacy scores readable on older servers. Never derive capacity from them.
      const observed = reports.get(item.cluster_id);
      const verified = !quality || (observed && Date.parse(observed) === Date.parse(item.observed_at));
      return verified && item.data_quality !== "missing"
        ? item
        : { ...item, status: "unknown" as const, score: null, data_quality: "missing" as const, triggered_sli_ids: [] };
    }),
  };
  return { capacities, health };
}

function ageKnown(age?: number): age is number {
  return typeof age === "number" && age >= 0 && Number.isFinite(age);
}

export function sourceAge(age: number | undefined, m: HealthQualityMessages) {
  return ageKnown(age) ? m.age(Math.floor(age / 60_000)) : m.unknown;
}

export function sourceGap(source: DataSourceStatus, m: HealthQualityMessages) {
  if (source.availability === "queryable" && !ageKnown(source.freshness_ms)) {
    return `${source.id} · ${m.missingAge}`;
  }
  if (source.detail?.trim()) return source.detail;
  if (source.availability !== "queryable") return `${source.id} · ${m.availability[source.availability] ?? m.unknown}`;
  return m.noGap;
}

export function summarizeCapability(capability: CapabilitySnapshot | undefined, m: HealthQualityMessages) {
  const sources = capability?.data_sources;
  if (!sources?.length) return { freshness: m.unknown, coverage: m.unknown, gap: m.noSources };
  const queryable = sources.filter((source) => source.availability === "queryable").length;
  const ages = sources.map((source) => source.freshness_ms).filter(ageKnown);
  const gap = sources.find((source) => source.availability !== "queryable") ??
    sources.find((source) => !ageKnown(source.freshness_ms));
  const oldest = sourceAge(Math.max(...ages), m);
  return {
    freshness: `${oldest} · ${m.unknownCount(sources.length - ages.length)}`,
    coverage: `${Math.round((queryable / sources.length) * 100)}%`,
    gap: gap ? sourceGap(gap, m) : m.noGap,
  };
}
