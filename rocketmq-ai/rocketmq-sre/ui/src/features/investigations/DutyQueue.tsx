import { ArrowRight } from "lucide-react";
import { useCallback, useState } from "react";
import { Link } from "react-router-dom";

import { ApiError } from "@/api/client";
import type { CollectionEnvelope, WorkflowListOptions } from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { DataState, DataSurface } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { resourcePath, withinWindow } from "@/context/workspaceScope";
import { useSreData } from "@/data/SreDataContext";
import { DutyWorkspace } from "@/features/duty/DutyWorkspace";
import { legacyQuality, qualityFields } from "@/features/incidents/incidentQuality";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useWorkflowProgress } from "@/hooks/useWorkflowProgress";
import { useIncidentInboxMessages } from "@/i18n/incidentInboxMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";
import { usePageSnapshot } from "@/webmcp/usePageTool";

import { investigationInScope, investigationStatusLabels } from "./investigationPresentation";

function useDutyPage<T>(
  clusterId: string,
  read: (cluster: string, signal: AbortSignal, options?: WorkflowListOptions) => Promise<CollectionEnvelope<T>>,
) {
  const [history, setHistory] = useState<string[]>([]);
  const cursor = history.at(-1);
  const load = useCallback(async (signal: AbortSignal) => {
    if (!clusterId) return;
    try {
      const page = cursor
        ? await read(clusterId, signal, { cursor, limit: 50 })
        : await read(clusterId, signal);
      return { page };
    } catch (error) {
      // Replace any previously successful snapshot, including during the next retry.
      const denied = error instanceof ApiError && (error.status === 401 || error.status === 403);
      return { denied: denied ? error : undefined };
    }
  }, [clusterId, cursor, read]);
  const { data, loading, reload } = useAsyncResource(load);
  const page = data?.page;
  const next = page?.next_cursor;
  return {
    page, loading, reload, denied: data?.denied,
    number: history.length + 1,
    previous: cursor ? () => setHistory(history.slice(0, -1)) : undefined,
    next: next && !history.includes(next) ? () => setHistory([...history, next]) : undefined,
  };
}

export function DutyQueue() {
  const scope = useWorkspaceScope();
  const [attempt, setAttempt] = useState(0);
  // A rejected scope invalidates both histories. Retry from empty, freshly authorized pages.
  return <DutyWorkspace home legacy={
    <ScopedDutyQueue key={`${scope.scopeKey}:${attempt}`} restart={() => setAttempt(attempt + 1)} />
  } />;
}

function ScopedDutyQueue({ restart }: { restart: () => void }) {
  const { api, clusters } = useSreData();
  const auth = useAuth();
  const scope = useWorkspaceScope();
  const m = useIncidentInboxMessages();
  const { locale, timeZone, formatDateTime } = useOperatorPreferences();
  const english = locale === "en-US";
  const cluster = clusters?.find(({ id }) => id === scope.clusterId)?.external_cluster_key ?? scope.clusterId;
  const investigationSource = useDutyPage(scope.clusterId, api.listInvestigations);
  const incidentSource = useDutyPage(scope.clusterId, api.listIncidents);
  const { reload: reloadInvestigations } = investigationSource;
  const { reload: reloadIncidents } = incidentSource;
  const refresh = useCallback(async () => {
    await Promise.all([reloadInvestigations(), reloadIncidents()]);
  }, [reloadInvestigations, reloadIncidents]);
  const denied = investigationSource.denied ?? incidentSource.denied;
  useWorkflowProgress(denied ? "" : scope.clusterId, refresh);
  const loading = investigationSource.loading || incidentSource.loading;
  const investigationPage = denied ? undefined : investigationSource.page;
  const incidentPage = denied ? undefined : incidentSource.page;
  const path = resourcePath(scope);
  const tenantId = auth.session?.tenantId ?? "";
  const investigations =
    investigationPage?.items.filter(
      (view) =>
        investigationInScope(view, scope, tenantId) &&
        !["closed", "promoted"].includes(view.investigation.status),
    ) ?? [];
  const incidents =
    incidentPage?.items.filter(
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
      quality: null,
      kind: m.queueInvestigation,
      title: investigation.title,
      status: investigation.status,
      statusLabel: investigationStatusLabels[investigation.status][locale === "en-US" ? 1 : 0],
      updatedAt: investigation.updated_at,
      to: `/investigations/${investigation.id}`,
    })),
    ...incidents.map((view) => {
      const { incident } = view;
      // Legacy HTTP lists omit revision details. Only the demo supplies full views.
      return {
        id: incident.id,
        type: "incident",
        quality: legacyQuality(api.listDutyIncidents ? undefined : view),
        kind: m.queueIncident,
        title: incident.title,
        status: incident.status,
        statusLabel: m.statusLabels[incident.status],
        updatedAt: incident.updated_at,
        to: `/incidents/${incident.id}`,
      };
    }),
  ].sort(
    (a, b) =>
      Number(b.status === "needs_evidence") -
      Number(a.status === "needs_evidence") ||
      Date.parse(b.updatedAt) - Date.parse(a.updatedAt),
  );
  const unavailable = !investigationPage || !incidentPage;
  const hasPage = !!(investigationPage || incidentPage);
  const hasNext = !!(investigationSource.next || incidentSource.next);
  const hasPrevious = !!(investigationSource.previous || incidentSource.previous);
  const truncated = [investigationPage, incidentPage].some((page) => page?.partial || page?.next_cursor);
  const partial = hasPrevious || truncated;
  let coverage = m.queuePartial;
  if (!rows.length && hasNext) {
    coverage = english ? "No matches on this page. More records are available." : "本页没有匹配项，仍有更多记录。";
  } else if (!rows.length && hasPrevious) {
    coverage = english ? "No matches on this page. Check previous pages." : "本页没有匹配项，可回看上一页。";
  } else if (hasPrevious && !truncated) {
    coverage = english ? "Last page. Counts exclude previous pages." : "已到末页，计数不含之前的页面。";
  }
  const visibleRows = rows.slice(0, 8);
  const pendingEvidence = !unavailable
    ? rows.filter((row) => row.status === "needs_evidence").length : null;
  const observations = [investigationPage?.observed_at, incidentPage?.observed_at]
    .filter((value): value is string => !!value && Number.isFinite(Date.parse(value)))
    .sort((a, b) => Date.parse(b) - Date.parse(a));
  usePageSnapshot("get_duty_overview",
    "Read visible follow-up counts and up to eight prioritized duty items for this workspace and time window.",
    scope.scopeKey,
    !loading && hasPage ? {
        investigation_count: investigationPage ? investigations.length : null,
        incident_count: incidentPage ? incidents.length : null,
        pending_evidence_count: pendingEvidence,
        observed_at: observations[0] ?? null,
        partial: partial || unavailable,
        has_more: rows.length > visibleRows.length || hasNext,
        items: visibleRows.map(({ id, type, status, updatedAt, quality }) => ({
          id, type, status, updated_at: updatedAt,
          ...(quality && { diagnosis: qualityFields(quality) }),
        })),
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
      <div className="duty-queue-scope">
        <span>{cluster}</span>
        <span>
          {english ? "Fixed window" : "固定时间窗"}{" "}
          <time dateTime={scope.window.start}>{formatDateTime(scope.window.start)}</time>
          {" – "}
          <time dateTime={scope.window.end}>{formatDateTime(scope.window.end)}</time>
          {" · "}{timeZone}
        </span>
        <span>
          {english ? "Last successful read" : "最后成功读取"}{" "}
          {observations[0] ? <time dateTime={observations[0]}>{formatDateTime(observations[0])}</time> : "—"}
        </span>
        <span>{english ? "Counts and filters apply to the current pages" : "仅筛选和统计当前页"}</span>
        {!unavailable && incidents.length > 0 && (
          <Button size="sm" variant="outline" disabled={loading} onClick={refresh}>{m.refresh}</Button>
        )}
      </div>
      <div className="duty-queue-summary">
        <span>
          {m.queueInvestigation} <strong>{investigationPage ? investigations.length : "—"}</strong>
        </span>
        <span>
          {m.queueIncident} <strong>{incidentPage ? incidents.length : "—"}</strong>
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
        loading={loading && !hasPage && !denied}
        error={denied ?? (!hasPage ? new Error("unavailable") : undefined)}
        empty={!loading && !unavailable && !partial && !rows.length}
        emptyTitle={m.queueEmpty}
        emptyDescription={m.queueEmptyHint}
        onRetry={denied ? restart : refresh}
      />
      {!loading && hasPage && unavailable && (
        <div className="inline-alert warning" role="alert">
          <span>{!investigationPage ? m.queueInvestigationsUnavailable : m.queueIncidentsUnavailable}</span>
          <Button size="sm" variant="ghost" onClick={refresh}>{m.refresh}</Button>
        </div>
      )}
      {!loading && hasPage && partial && (
        <p className="inline-alert warning" role="status">{coverage}</p>
      )}
      {!denied && (hasPrevious || hasNext) && (
        <div className="duty-queue-pages">
          {[
            { kind: m.queueInvestigation, source: investigationSource },
            { kind: m.queueIncident, source: incidentSource },
          ].map(
            ({ kind, source }) => (source.previous || source.next) && (
              <div role="group" aria-label={kind} key={kind}>
                <span>{kind} · {english ? `Page ${source.number}` : `第 ${source.number} 页`}</span>
                <Button size="sm" variant="outline" aria-label={`${kind} ${m.previousPage}`}
                  disabled={loading || !source.previous} onClick={source.previous}>{m.previousPage}</Button>
                <Button size="sm" variant="outline" aria-label={`${kind} ${m.nextPage}`}
                  disabled={loading || !source.next} onClick={source.next}>{m.nextPage}</Button>
              </div>
            ),
          )}
        </div>
      )}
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
                  {row.quality && (
                    <small>
                      {row.quality.revisions === null ? m.revisionsUnknown : `${m.revisions} ${row.quality.revisions}`}
                      {row.quality.partial && ` · ${m.partialDiagnosis}`}
                      {" · "}{row.quality.revisions === null ? m.gapReason.summary_missing : m.gapReason.unknown_freshness_policy}
                    </small>
                  )}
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
