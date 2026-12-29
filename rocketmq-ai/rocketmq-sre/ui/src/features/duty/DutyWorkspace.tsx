import { useState, type ReactNode } from "react";
import { Link, useLocation } from "react-router-dom";

import { ApiError, type SreApi } from "@/api/client";
import { useAuth } from "@/auth/AuthContext";
import { DataSurface } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { useSreData } from "@/data/SreDataContext";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { DutyControls, DutyGroups } from "./DutyControls";
import { DutyRows } from "./DutyRows";
import { useDutyMessages } from "./messages";
import { dutySearch, selection, visitKey, type Selection } from "./scope";
import { useDutyQueue, type DutyQueueState } from "./useDutyQueue";
import { useDutyTools } from "./useDutyTools";
import "./duty.css";

type Props = { home?: boolean; legacy: ReactNode };

export function DutyWorkspace({ home = false, legacy }: Props) {
  const { api } = useSreData();
  const scope = useWorkspaceScope();
  const location = useLocation();
  const { timeZone } = useOperatorPreferences();
  const { status, session } = useAuth();
  const [attempt, setAttempt] = useState(0);
  const m = useDutyMessages();
  if (!api.listDutyQueue) return <>{legacy}</>;
  if (status !== "authenticated" || !session?.tenantId || !session.clusterIds.includes(scope.clusterId) || scope.invalid) {
    return <p role="alert" className="inline-alert warning">{m.denied}</p>;
  }
  const state = selection(scope, location.search, home, timeZone);
  if (!state) {
    return (
      <div role="alert" className="inline-alert warning">
        {m.invalid}
        <Link to={{ pathname: location.pathname, search: scope.searchFor("?duty_mode=follow") }}>{m.reset}</Link>
      </div>
    );
  }
  const key = JSON.stringify([scope.scopeKey, visitKey(home, state), attempt]);
  return (
    <ScopedQueue key={key} home={home} legacy={legacy} read={api.listDutyQueue} initial={state}
      restart={() => { scope.dutyVisits.delete(visitKey(home, state)); setAttempt(n => n + 1); }} />
  );
}

function ScopedQueue({ home, legacy, read, initial, restart }: Props & {
  home: boolean;
  read: NonNullable<SreApi["listDutyQueue"]>;
  initial: Selection;
  restart: () => void;
}) {
  // The owner key above covers the complete query. Background updates
  // change only this panel's data, never the workspace URL or outlet key.
  const [state] = useState(initial);
  const queue = useDutyQueue(read, state, home);
  useDutyTools(queue, home);
  const m = useDutyMessages();
  const { clusters } = useSreData();
  const { formatDateTime } = useOperatorPreferences();
  const cluster = clusters?.find(c => c.id === state.query.cluster_id)?.external_cluster_key ?? state.query.cluster_id;
  if (queue.missing) return <><p className="inline-alert warning" role="status">{m.fallback}</p>{legacy}</>;

  const title = home ? m.queue : state.query.view === "incidents" ? m.inbox : m.overview;
  const controls = (
    <div className="duty-actions">
      {home && <Link className="table-link" to="/operations">{m.handoff} →</Link>}
      {home && <Link className="table-link" to="/changes">{m.pendingApproval} →</Link>}
      <Button size="sm" variant="outline" disabled={queue.loading} onClick={restart}>{m.refresh}</Button>
    </div>
  );
  const body = (
    <>
      <DutyControls home={home} state={state} queue={queue} />
      <div className="duty-queue-pages">
        <span>
          {cluster} · {queue.following && !queue.error && !queue.expired ? m.live : m.paused}
          {queue.observed && <> · {m.lastRead} <time dateTime={queue.observed}>{formatDateTime(queue.observed)}</time></>}
        </span>
        {!home && (
          <div role="group" aria-label={m.page}>
            <Button size="sm" variant="outline" disabled={queue.loading || !queue.previous}
              onClick={queue.previous}>{m.previousPage}</Button>
            <span aria-live="polite">{m.page} {queue.index}</span>
            <Button size="sm" variant="outline" disabled={queue.loading || !queue.next}
              onClick={queue.next}>{m.nextPage}</Button>
          </div>
        )}
      </div>
      {queue.updates && !queue.error && (
        <div className="inline-alert warning" role="status">
          <span>{m.updates}</span>
          <Button size="sm" variant="outline" onClick={restart} disabled={queue.loading}>{m.latest}</Button>
        </div>
      )}
      <QueueNotice queue={queue} state={state} />
      <DutyGroups home={home} state={state} queue={queue} />
      <DutyRows home={home} queue={queue} />
    </>
  );
  return home ? (
    <DataSurface className="duty-queue duty-snapshot" title={title} description={m.homeHint} meta={controls}>
      {body}
    </DataSurface>
  ) : (
    <div className="page incident-inbox-page">
      <header className="incident-inbox-heading"><h1>{title}</h1>{controls}</header>
      <section className="data-surface duty-queue duty-snapshot" aria-label={title}>
        <p className="duty-explainer">{m.inboxHint}</p>
        {body}
      </section>
    </div>
  );
}

function QueueNotice({ queue, state }: { queue: DutyQueueState; state: Selection }) {
  const m = useDutyMessages();
  const scope = useWorkspaceScope();
  const { error, expired, page } = queue;
  if (error instanceof ApiError && [401, 403].includes(error.status)) {
    return <p role="alert" className="inline-alert warning">{m.denied}</p>;
  }
  if (expired || error instanceof ApiError && error.status === 409) {
    const code = error instanceof ApiError ? error.code : "";
    const label = code === "duty_group_empty" ? m.gone
      : code === "duty_group_truncated" ? m.narrow
      : code === "duty_query_mismatch" ? m.mismatch : m.snapshotExpired;
    return <p role="alert" className="inline-alert warning">{label}</p>;
  }
  if (queue.compareUnsupported) return <p role="status" className="inline-alert warning">{m.unsupported}</p>;
  if (error) return <p role="alert" className="inline-alert warning">{m.readError}</p>;
  if (!page) return <p role="status" className="duty-explainer">{m.loading}</p>;
  if (page.partial) return (
    <div role="status" className="inline-alert warning">
      {m.narrow}
      {page.view === "overview" && <Link className="table-link" to={{
        pathname: "/incidents", search: dutySearch(scope, { query: { ...state.query, view: "incidents" }, day: state.day, carry: false }, false),
      }}>{m.inbox}</Link>}
    </div>
  );
  if (!page.items.length) return <p role="status" className="duty-explainer">{m.awaiting}</p>;
  return null;
}
