import { ArrowRight } from "lucide-react";
import { useCallback } from "react";
import { Link } from "react-router-dom";

import { ApiError } from "@/api/client";
import { useAuth } from "@/auth/AuthContext";
import { DataState, DataSurface } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { resourcePath, withinWindow } from "@/context/workspaceScope";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useWorkflowProgress } from "@/hooks/useWorkflowProgress";
import { useIncidentInboxMessages } from "@/i18n/incidentInboxMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";
import { usePageSnapshot } from "@/webmcp/usePageTool";

import { investigationInScope, investigationStatusLabels } from "./investigationPresentation";

export function DutyQueue() {
  const { api } = useSreData();
  const auth = useAuth();
  const scope = useWorkspaceScope();
  const m = useIncidentInboxMessages();
  const { locale, timeZone, formatDateTime } = useOperatorPreferences();
  const load = useCallback(
    async (signal: AbortSignal) => {
      if (!scope.clusterId) return undefined;
      const [investigations, incidents] = await Promise.allSettled([
        api.listInvestigations(scope.clusterId, signal),
        api.listIncidents(scope.clusterId, signal),
      ]);
      return {
        denied: [investigations, incidents].some(
          (result) => result.status === "rejected" && result.reason instanceof ApiError &&
            (result.reason.status === 401 || result.reason.status === 403),
        ),
        investigations:
          investigations.status === "fulfilled"
            ? investigations.value
            : undefined,
        incidents:
          incidents.status === "fulfilled" ? incidents.value : undefined,
      };
    },
    [api, scope.clusterId],
  );
  const resource = useAsyncResource(load);
  useWorkflowProgress(scope.clusterId, resource.reload);
  const path = resourcePath(scope);
  const tenantId = auth.session?.tenantId ?? "";
  const investigations =
    resource.data?.investigations?.items.filter(
      (view) =>
        investigationInScope(view, scope, tenantId) &&
        !["closed", "promoted"].includes(view.investigation.status),
    ) ?? [];
  const incidents =
    resource.data?.incidents?.items.filter(
      ({ incident }) =>
        incident.tenant_id === tenantId &&
        incident.cluster_id === scope.clusterId &&
        (!path ||
          scope.resourceKind === "cluster" ||
          incident.resource === path) &&
        withinWindow(incident.updated_at, scope.window) &&
        incident.status !== "resolved",
    ) ?? [];
  const rows = [
    ...investigations.map(({ investigation }) => ({
      id: investigation.id,
      type: "investigation",
      kind: m.queueInvestigation,
      title: investigation.title,
      status: investigation.status,
      statusLabel: investigationStatusLabels[investigation.status][locale === "en-US" ? 1 : 0],
      updatedAt: investigation.updated_at,
      to: `/investigations/${investigation.id}`,
    })),
    ...incidents.map(({ incident }) => ({
      id: incident.id,
      type: "incident",
      kind: m.queueIncident,
      title: incident.title,
      status: incident.status,
      statusLabel: m.statusLabels[incident.status],
      updatedAt: incident.updated_at,
      to: `/incidents/${incident.id}`,
    })),
  ].sort(
    (a, b) =>
      Number(b.status === "needs_evidence") -
      Number(a.status === "needs_evidence") ||
      Date.parse(b.updatedAt) - Date.parse(a.updatedAt),
  );
  const investigationsMissing = resource.data && !resource.data.investigations;
  const incidentsMissing = resource.data && !resource.data.incidents;
  const unavailable = investigationsMissing || incidentsMissing;
  const partial = [resource.data?.investigations, resource.data?.incidents]
    .some((page) => page?.partial || page?.next_cursor);
  const visibleRows = rows.slice(0, 8);
  const pendingEvidence = resource.data && !unavailable
    ? rows.filter((row) => row.status === "needs_evidence").length : null;
  const observations = [resource.data?.investigations?.observed_at, resource.data?.incidents?.observed_at]
    .filter((value): value is string => !!value && Number.isFinite(Date.parse(value)))
    .sort((a, b) => Date.parse(b) - Date.parse(a));
  usePageSnapshot("get_duty_overview",
    "Read visible follow-up counts and up to eight prioritized duty items for this workspace and time window.",
    scope.scopeKey,
    !resource.loading && !resource.error && !resource.data?.denied &&
      (resource.data?.investigations || resource.data?.incidents) ? {
        investigation_count: investigationsMissing ? null : investigations.length,
        incident_count: incidentsMissing ? null : incidents.length,
        pending_evidence_count: pendingEvidence,
        observed_at: observations[0] ?? null,
        partial: partial || !!unavailable,
        has_more: rows.length > visibleRows.length || !!(resource.data.investigations?.next_cursor || resource.data.incidents?.next_cursor),
        items: visibleRows.map(({ id, type, status, updatedAt }) => ({ id, type, status, updated_at: updatedAt })),
      } : undefined,
  );

  return (
    <DataSurface
      className="duty-queue"
      title={m.queue}
      description={m.queueHint}
      meta={
        <Button asChild size="sm" variant="ghost">
          <Link to="/operations">
            {m.handoff}
            <ArrowRight aria-hidden="true" size={16} />
          </Link>
        </Button>
      }
    >
      <div className="duty-queue-summary">
        <span>
          {m.queueInvestigation} <strong>{resource.data?.investigations ? investigations.length : "—"}</strong>
        </span>
        <span>
          {m.queueIncident} <strong>{resource.data?.incidents ? incidents.length : "—"}</strong>
        </span>
        <span>
          {m.pendingEvidence}{" "}
          <strong>
            {pendingEvidence ?? "—"}
          </strong>
        </span>
        <Link className="table-link" to="/changes">
          {m.pendingApproval} →
        </Link>
      </div>
      <DataState
        loading={resource.loading && !resource.data}
        error={
          resource.error || (investigationsMissing && incidentsMissing ? new Error("unavailable") : undefined)
        }
        empty={!resource.loading && !unavailable && !rows.length}
        emptyTitle={m.queueEmpty}
        emptyDescription={m.queueEmptyHint}
        onRetry={resource.reload}
      />
      {investigationsMissing !== incidentsMissing && (
        <div className="inline-alert warning" role="alert">
          <span>{investigationsMissing ? m.queueInvestigationsUnavailable : m.queueIncidentsUnavailable}</span>
          <Button size="sm" variant="ghost" onClick={resource.reload}>{m.refresh}</Button>
        </div>
      )}
      {partial && <p className="inline-alert warning">{m.queuePartial}</p>}
      {rows.length > 0 && (
        <table className="duty-queue-table" aria-label={m.queue}>
          <thead>
            <tr>
              <th scope="col">{m.queueKind}</th>
              <th scope="col">{m.queueItem}</th>
              <th scope="col">{m.status}</th>
              <th scope="col">{m.updated} · {timeZone}</th>
            </tr>
          </thead>
          <tbody>
            {visibleRows.map((row) => (
              <tr key={row.to}>
                <td>{row.kind}</td>
                <td>
                  <Link to={{ pathname: row.to, search: scope.searchFor() }}>{row.title}</Link>
                </td>
                <td className={row.status === "needs_evidence" ? "duty-needs-evidence" : undefined}>
                  {row.statusLabel}
                </td>
                <td><time dateTime={row.updatedAt}>{formatDateTime(row.updatedAt)}</time></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {rows.length > 8 && (
        <div className="investigation-related-links">
          <Link className="table-link" to="/investigations">
            {m.investigations} →
          </Link>
          <Link className="table-link" to="/incidents">
            {m.incidents} →
          </Link>
        </div>
      )}
    </DataSurface>
  );
}
