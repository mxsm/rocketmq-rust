import { Boxes, ShieldCheck } from "lucide-react";
import { useMemo } from "react";

import type { FleetInspectionRun, FleetRegistration } from "@/api/enterpriseTypes";
import {
  EnterpriseBoundary,
  EnterpriseMetric,
  EnterprisePageFooter,
  EnterpriseScopeBar,
  EnterpriseStatus,
} from "@/components/EnterprisePrimitives";
import { PageHeader } from "@/components/PageHeader";
import { DataState, DataSurface } from "@/components/Phase1Primitives";
import {
  exportCsv,
  useEnterpriseData,
  useVirtualRows,
} from "@/hooks/useEnterpriseData";
import { useFleetMessages } from "@/i18n/fleetMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { usePageSnapshot, usePageToolSession } from "@/webmcp/usePageTool";
import { canReadEnterprise, includesRecord } from "@/features/reliability/enterpriseScope";

const PAGE_SIZE = 50;
const ROW_HEIGHT = 58;
const VIEWPORT_HEIGHT = 464;

export function EnterpriseFleetPage() {
  const resource = useEnterpriseData("fleet");
  const m = useFleetMessages();
  const { locale, timeZone } = useOperatorPreferences();
  const clock = useMemo(
    () => new Intl.DateTimeFormat(locale, { timeZone, timeStyle: "medium", hour12: false }),
    [locale, timeZone],
  );
  const snapshot = resource.data;
  const filteredRegistrations = useMemo(
    () =>
      snapshot
        ? filterRegistrations(
            snapshot.fleet.registrations,
            resource.filters,
          )
        : [],
    [resource.filters, snapshot],
  );
  const pageCount = Math.max(
    1,
    Math.ceil(filteredRegistrations.length / PAGE_SIZE),
  );
  const currentPage = Math.min(resource.filters.page, pageCount);
  const pageRows = filteredRegistrations.slice(
    (currentPage - 1) * PAGE_SIZE,
    currentPage * PAGE_SIZE,
  );
  const virtual = useVirtualRows(
    pageRows.length,
    ROW_HEIGHT,
    VIEWPORT_HEIGHT,
  );
  const owners = useMemo(
    () =>
      snapshot
        ? [...new Set(snapshot.fleet.registrations.map((item) => item.owner))].sort()
        : [],
    [snapshot],
  );
  const health = useMemo(
    () => fleetHealth(snapshot?.fleet.registrations ?? []),
    [snapshot],
  );
  const runningInspection = snapshot?.inspections.items.find(
    (inspection) => inspection.state === "running",
  );
  const progress = runningInspection && inspectionProgress(runningInspection);
  const session = usePageToolSession();
  const visible = pageRows.filter((row) => includesRecord(session, row));
  usePageSnapshot("get_fleet_summary", "Summarize the authorized fleet registrations on the current filtered directory page.",
    JSON.stringify([resource.filters, currentPage]), session && canReadEnterprise(session) && !resource.loading &&
    snapshot && snapshot.fleet.tenant.id === session.tenantId ? {
      observed_at: snapshot.fleet.observed_at, region: resource.filters.region || null, page: currentPage,
      visible_count: visible.length, active: visible.filter((r) => r.state === "active").length,
      degraded: visible.filter((r) => r.state === "read_only_degraded").length,
      states: visible.map(({ cluster_id, state }) => ({ cluster_id, state })), partial: visible.length !== pageRows.length,
      has_more: currentPage < pageCount,
    } : undefined);

  const download = () => {
    exportCsv(
      `rocketmq-fleet-${new Date().toISOString().slice(0, 10)}.csv`,
      [
        "cluster",
        "tenant",
        "region",
        "environment",
        "owner",
        "state",
        "revision",
        "updated_at",
      ],
      filteredRegistrations.map((registration) => [
        registration.external_cluster_key,
        registration.tenant_id,
        registration.region_id,
        registration.environment,
        registration.owner,
        registration.state,
        registration.lifecycle_revision,
        registration.updated_at,
      ]),
    );
  };

  return (
    <div className="page enterprise-page fleet-command-page">
      <PageHeader
        title={m.title}
        description={m.description}
        actions={
          <EnterpriseBoundary>
            {m.boundary}
          </EnterpriseBoundary>
        }
      />

      <DataState
        empty={!resource.loading && !snapshot}
        error={resource.error}
        loading={resource.loading && !snapshot}
        onRetry={resource.reload}
      />

      {snapshot && (
        <>
          <section className="enterprise-metric-grid">
            <EnterpriseMetric
              detail={`${snapshot.fleet.tenant.name} · ${snapshot.fleet.fleet.owner}`}
              label={m.managed}
              value={snapshot.fleet.registrations.length}
            />
            <EnterpriseMetric
              detail={m.healthSummary(health.degraded, health.onboarding)}
              label={m.active}
              value={health.active}
            />
            <EnterpriseMetric
              detail={m.activeRegions(snapshot.fleet.regions.filter((region) => region.active).length)}
              label={m.regions}
              value={snapshot.fleet.regions.length}
            />
            <EnterpriseMetric
              detail={
                runningInspection
                  ? m.inspected(runningInspection.completed_clusters, runningInspection.cluster_ids.length)
                  : m.noInspection
              }
              label={m.progress}
              value={progress ?? (runningInspection ? "—" : m.idle)}
            />
          </section>

          <EnterpriseScopeBar
            searchContext="fleet"
            filters={resource.filters}
            onExport={download}
            onFilter={resource.setFilter}
            onReset={resource.resetFilters}
            owners={owners}
            regions={snapshot.fleet.regions.map((region) => ({
              id: region.id,
              label: region.display_name,
            }))}
          />

          <section className="fleet-region-strip" aria-label={m.regionalStatus}>
            {snapshot.fleet.regions.map((region) => {
              const regionClusters = snapshot.fleet.registrations.filter(
                (registration) => registration.region_id === region.id,
              );
              const degraded = regionClusters.filter(
                (registration) =>
                  registration.state === "read_only_degraded",
              ).length;
              return (
                <button
                  aria-pressed={resource.filters.region === region.id}
                  key={region.id}
                  onClick={() =>
                    resource.setFilter(
                      "region",
                      resource.filters.region === region.id ? "" : region.id,
                    )
                  }
                  type="button"
                >
                  <span>
                    {region.display_name}
                  </span>
                  <strong>{regionClusters.length}</strong>
                  <small>
                    {m.regionDegraded(degraded)}
                    {region.residency_tags.length > 0 && ` · ${region.residency_tags.join(" / ")}`}
                  </small>
                </button>
              );
            })}
          </section>

          <section className="enterprise-split-grid fleet-primary-grid">
            <DataSurface
              className="fleet-registry-surface"
              meta={
                <span className="surface-meta">
                  {m.clusters(filteredRegistrations.length)} · {timeZone}
                </span>
              }
              title={m.registry}
            >
              <div role="table" aria-label={m.registry} aria-rowcount={pageRows.length + 1}>
                <div className="fleet-table-header" role="row" aria-rowindex={1}>
                  <span role="columnheader">{m.cluster}</span>
                  <span role="columnheader">{m.regionEnv}</span>
                  <span role="columnheader">{m.owner}</span>
                  <span role="columnheader">{m.state}</span>
                  <span role="columnheader">{m.revision}</span>
                  <span role="columnheader">{m.updated}</span>
                </div>
                <div
                  className="fleet-virtual-viewport"
                  onScroll={virtual.onScroll}
                  role="rowgroup"
                  style={{ maxHeight: VIEWPORT_HEIGHT }}
                  tabIndex={pageRows.length * ROW_HEIGHT > VIEWPORT_HEIGHT ? 0 : undefined}
                >
                  <div
                    className="fleet-virtual-spacer"
                    style={{ height: virtual.totalHeight }}
                  >
                    <div
                      className="fleet-virtual-window"
                      style={{ transform: `translateY(${virtual.offsetTop}px)` }}
                    >
                      {pageRows
                        .slice(virtual.start, virtual.end)
                        .map((registration, index) => (
                          <FleetRow
                            key={registration.cluster_id}
                            registration={registration}
                            clock={clock}
                            rowIndex={virtual.start + index + 2}
                            region={
                              snapshot.fleet.regions.find(
                                (region) =>
                                  region.id === registration.region_id,
                              )?.display_name ?? registration.region_id
                            }
                          />
                        ))}
                    </div>
                  </div>
                </div>
              </div>
              {pageRows.length === 0 && (
                <p className="fleet-empty" role="status">{m.empty}</p>
              )}
              <EnterprisePageFooter
                onPage={(page) => resource.setFilter("page", page)}
                page={currentPage}
                pageSize={PAGE_SIZE}
                total={filteredRegistrations.length}
              />
            </DataSurface>

            <div className="fleet-side-stack">
              <DataSurface
                description={m.priorityOrder}
                title={m.priorities}
              >
                <div className="fleet-worst-list">
                  {worstRegistrations(snapshot.fleet.registrations).map(
                    (registration) => (
                      <article key={registration.cluster_id}>
                        <div>
                          <strong>{registration.external_cluster_key}</strong>
                          <small>
                            {registration.owner} · r{registration.lifecycle_revision}
                          </small>
                        </div>
                        <EnterpriseStatus value={registration.state} label={m.registration[registration.state]} />
                      </article>
                    ),
                  )}
                </div>
              </DataSurface>

              <DataSurface
                description={m.inspectionDetail}
                title={m.inspections}
              >
                <div className="fleet-inspection-list">
                  {snapshot.inspections.items.map((inspection) => (
                    <article key={inspection.id}>
                      <header>
                        <span>
                          <Boxes size={14} />
                          {inspection.pack_ids.join(" + ")}
                        </span>
                        <EnterpriseStatus value={inspection.state} label={m.inspection[inspection.state]} />
                      </header>
                      <div className="fleet-progress-track">
                        <span
                          style={{
                            width: inspectionProgress(inspection) ?? "0%",
                          }}
                        />
                      </div>
                      <footer>
                        <span>
                          {m.inspected(inspection.completed_clusters, inspection.cluster_ids.length)}
                        </span>
                        <span>
                          {m.concurrency} {inspection.max_concurrency} ·{" "}
                          {Math.round(inspection.model_token_budget / 1_000)}K
                          tokens
                        </span>
                      </footer>
                    </article>
                  ))}
                </div>
              </DataSurface>
            </div>
          </section>

          <aside className="enterprise-assurance-strip">
            <ShieldCheck size={16} />
            <strong>{m.access}</strong>
            <span>
              {m.accessDetail}
            </span>
            <code>{snapshot.fleet.schema_version}</code>
          </aside>
        </>
      )}
    </div>
  );
}

function FleetRow({
  registration,
  region,
  clock,
  rowIndex,
}: {
  registration: FleetRegistration;
  region: string;
  clock: Intl.DateTimeFormat;
  rowIndex: number;
}) {
  const m = useFleetMessages();
  const updated = Date.parse(registration.updated_at);
  return (
    <div className="fleet-table-row" role="row" aria-rowindex={rowIndex}>
      <span role="cell">
        <strong>{registration.external_cluster_key}</strong>
        <small>{registration.cluster_id}</small>
      </span>
      <span role="cell">
        <strong>{region}</strong>
        <small>{registration.environment}</small>
      </span>
      <span role="cell">{registration.owner}</span>
      <span role="cell">
        <EnterpriseStatus value={registration.state} label={m.registration[registration.state]} />
      </span>
      <code role="cell">r{registration.lifecycle_revision}</code>
      <span role="cell">
        <time dateTime={registration.updated_at} title={registration.updated_at}>
          {Number.isFinite(updated) ? clock.format(updated) : "—"}
        </time>
      </span>
    </div>
  );
}

function inspectionProgress(inspection: FleetInspectionRun) {
  if (!inspection.cluster_ids.length) return undefined;
  return `${Math.min(100, Math.round(inspection.completed_clusters / inspection.cluster_ids.length * 100))}%`;
}

function filterRegistrations(
  registrations: FleetRegistration[],
  filters: ReturnType<typeof useEnterpriseData>["filters"],
) {
  const search = filters.search.trim().toLowerCase();
  return registrations.filter(
    (registration) =>
      (!filters.region || registration.region_id === filters.region) &&
      (!filters.environment ||
        registration.environment === filters.environment) &&
      (!filters.owner || registration.owner === filters.owner) &&
      (!filters.health ||
        (filters.health === "healthy"
          ? registration.state === "active"
          : filters.health === "degraded"
            ? registration.state === "read_only_degraded"
            : registration.state === filters.health)) &&
      (!search ||
        [
          registration.external_cluster_key,
          registration.cluster_id,
          registration.owner,
          registration.environment,
        ].some((value) => value.toLowerCase().includes(search))),
  );
}

function fleetHealth(registrations: FleetRegistration[]) {
  return {
    active: registrations.filter((item) => item.state === "active").length,
    degraded: registrations.filter(
      (item) => item.state === "read_only_degraded",
    ).length,
    onboarding: registrations.filter(
      (item) => item.state === "onboarding",
    ).length,
  };
}

function worstRegistrations(registrations: FleetRegistration[]) {
  const risk = (registration: FleetRegistration) =>
    registration.state === "read_only_degraded"
      ? 0
      : registration.state === "onboarding"
        ? 1
        : 2;
  return [...registrations]
    .sort(
      (left, right) =>
        risk(left) - risk(right) ||
        left.external_cluster_key.localeCompare(right.external_cluster_key),
    )
    .slice(0, 6);
}
