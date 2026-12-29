import { Link } from "react-router-dom";

import type { DutyQueueRow } from "@/api/types";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { summaryQuality } from "@/features/incidents/incidentQuality";
import { investigationStatusLabels } from "@/features/investigations/investigationPresentation";
import { useDeadlineClock } from "@/hooks/useDeadlineClock";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { useDutyMessages } from "./messages";
import { detailSearch } from "./scope";
import type { DutyQueueState } from "./useDutyQueue";

function Diagnosis({ row, now }: { row: DutyQueueRow; now: number }) {
  const m = useDutyMessages();
  if (row.kind !== "incident") return <>—</>;
  const { revisions, partial, stale, coveragePartial, gaps } = summaryQuality(row.diagnosis_summary, now);
  const diagnosis = partial === null ? m.diagnosisUnknown : partial ? m.partialDiagnosis : m.completeDiagnosis;
  const freshness = stale === null ? m.freshnessUnknown : stale ? m.stale : m.freshEvidence;
  const coverage = coveragePartial === null ? m.coverageUnknown
    : coveragePartial ? m.gapReason.incomplete_evidence : m.coverageComplete;
  return (
    <div className="duty-diagnosis">
      {revisions === null ? m.revisionsUnknown :
        <span>{revisions === 0 ? m.noRevisions : m.revisions} · <b>{revisions}</b></span>}
      {revisions !== 0 && (
        <>
          <small>{diagnosis} · {freshness}</small>
          <small>{coverage}</small>
        </>
      )}
      {gaps.map(gap => gap !== "no_diagnosis" && gap !== "evidence_stale" && gap !== "incomplete_evidence" &&
        <small key={gap} className="duty-carry">{m.gapReason[gap]}</small>)}
    </div>
  );
}

export function DutyRows({ queue, home }: { queue: DutyQueueState; home: boolean }) {
  const scope = useWorkspaceScope();
  const m = useDutyMessages();
  const { locale, formatDateTime } = useOperatorPreferences();
  const page = queue.page;
  // The evidence deadline is inclusive and independent of page expiry.
  const now = useDeadlineClock(home ? [] : (page?.items ?? []).map(row => {
    const deadline = new Date(Date.parse(row.diagnosis_summary?.valid_until ?? "") + 1);
    return Number.isFinite(deadline.getTime()) ? deadline.toISOString() : null;
  }));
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
              {!home && <td><Diagnosis row={row} now={now} /></td>}
              <td><time dateTime={row.updated_at}>{formatDateTime(row.updated_at)}</time></td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
