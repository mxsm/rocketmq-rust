import { ArrowRight } from "lucide-react";
import { useCallback } from "react";
import { Link } from "react-router-dom";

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
      kind: m.queueInvestigation,
      title: investigation.title,
      status: investigation.status,
      statusLabel: investigationStatusLabels[investigation.status][locale === "en-US" ? 1 : 0],
      updatedAt: investigation.updated_at,
      to: `/investigations/${investigation.id}`,
    })),
    ...incidents.map(({ incident }) => ({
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
            {!resource.data || unavailable
              ? "—"
              : rows.filter((row) => row.status === "needs_evidence").length}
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
            {rows.slice(0, 8).map((row) => (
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
