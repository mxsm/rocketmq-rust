import { Link } from "react-router-dom";

import type { DutyQueueRow } from "@/api/types";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { summaryQuality } from "@/features/incidents/incidentQueue";
import { investigationStatusLabels } from "@/features/investigations/investigationPresentation";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { useDutyMessages } from "./messages";
import { detailSearch } from "./scope";
import type { DutyQueueState } from "./useDutyQueue";

function Diagnosis({ row }: { row: DutyQueueRow }) {
  const m = useDutyMessages();
  if (row.kind !== "incident") return <>—</>;
  const quality = summaryQuality(row, Date.now());
  const count = row.diagnosis_summary?.revision_count;
  const countLabel = count == null ? m.revisionsUnknown : count === 0 ? m.noRevisions : m.revisions + " · " + count;
  const label = quality.stale ? m.stale : quality.partial === null
    ? m.unknownQuality : quality.partial ? m.incompleteDiagnosis : m.completeDiagnosis;
  return <>{countLabel}<small>{label}</small></>;
}

export function DutyRows({ queue, home }: { queue: DutyQueueState; home: boolean }) {
  const scope = useWorkspaceScope();
  const m = useDutyMessages();
  const { locale, formatDateTime } = useOperatorPreferences();
  const page = queue.page;
  if (!page?.items.length) return null;
  const statuses: Record<string, string> = { ...Object.fromEntries(Object.entries(investigationStatusLabels)
    .map(([status, labels]) => [status, labels[locale === "en-US" ? 1 : 0]])), ...m.statusLabels };
  return (
    <div className="duty-results">
      <table className="duty-queue-table" aria-label={home ? m.queue : m.inbox}>
        <thead>
          <tr>
            <th scope="col">{m.group}</th>
            <th scope="col">{m.queueItem}</th>
            <th scope="col">{m.status}</th>
            {!home && <th scope="col">{m.owner}</th>}
            {!home && <th scope="col">{m.diagnosis}</th>}
            <th scope="col">{m.updated}</th>
          </tr>
        </thead>
        <tbody>
          {(home ? page.items.slice(0, 8) : page.items).map(row => (
            <tr key={row.kind + row.id} data-severity={row.severity ?? undefined}>
              <td>
                <span className="duty-priority">{m.groups[row.group]}</span>
                {row.carry_over && <small className="duty-carry">{m.carry}</small>}
                {!home && row.due_at && <small>{m.due} · {formatDateTime(row.due_at)}</small>}
              </td>
              <td>
                <Link onClick={queue.rememberDetail} to={{
                  pathname: (row.kind === "incident" ? "/incidents/" : "/investigations/") + encodeURIComponent(row.id),
                  search: detailSearch(scope, page, row),
                }}>{row.title}</Link>
                <small>{row.kind === "incident" ? m.queueIncident : m.queueInvestigation}
                  {row.resource && " · " + row.resource}</small>
              </td>
              <td>
                {statuses[row.status]}
                {row.severity && <small>{m.severityLabels[row.severity]}</small>}
              </td>
              {!home && <td>{row.owner ?? m.unassigned}</td>}
              {!home && <td><Diagnosis row={row} /></td>}
              <td><time dateTime={row.updated_at}>{formatDateTime(row.updated_at)}</time></td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
