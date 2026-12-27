import { Link, useLocation, useNavigate } from "react-router-dom";

import type { DutyQueueQuery } from "@/api/types";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { useDutyMessages } from "./messages";
import { activeStatuses, dutySearch, terminalStatuses, type Selection } from "./scope";
import type { DutyQueueState } from "./useDutyQueue";

type Props = { state: Selection; queue: DutyQueueState; home: boolean };

export function DutyControls({ state, queue, home }: Props) {
  const scope = useWorkspaceScope();
  const location = useLocation();
  const navigate = useNavigate();
  const m = useDutyMessages();
  const { timeZone, formatDateTime } = useOperatorPreferences();
  const { query, day } = state;
  const { page } = queue;
  const update = (changes: Partial<DutyQueueQuery>, date = day) => {
    // A changed predicate starts a new read, without the old group handle.
    const next = { query: { ...query, ...changes }, day: date, carry: false };
    navigate({ pathname: location.pathname, search: dutySearch(scope, next, home) });
  };
  const calendar = new Intl.DateTimeFormat("sv-SE", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" });
  const localDate = day ?? calendar.format(new Date(queue.observed ?? scope.window.end));
  return (
    <>
      <div className="duty-toolbar">
        <label>{m.mode}
          <select className="native-select" value={query.mode} onChange={event => {
            const mode = event.target.value as DutyQueueQuery["mode"];
            update({ mode }, mode === "calendar" ? localDate : undefined);
          }}>
            <option value="follow">{m.follow}</option>
            <option value="absolute">{m.fixed}</option>
            <option value="calendar">{m.day}</option>
            <option value="all">{m.allDates}</option>
          </select>
        </label>
        {query.mode === "calendar" && (
          <label>{m.day} · {timeZone}
            <input type="date" value={day} onChange={event => {
              if (event.target.value) update({}, event.target.value);
            }} />
          </label>
        )}
        <label>{m.coverage}
          <select className="native-select" value={query.history ? "history" : "active"}
            onChange={e => update({ history: e.target.value === "history", status: undefined })}>
            <option value="active">{m.activeOnly}</option>
            <option value="history">{m.historyOnly}</option>
          </select>
        </label>
        {!home && (
          <>
            <label>{m.status}
              <select className="native-select" value={query.status ?? ""}
                onChange={e => update({ status: e.target.value as DutyQueueQuery["status"] || undefined })}>
                <option value="">{m.allStatus}</option>
                {(query.history ? terminalStatuses : activeStatuses).map(key =>
                  <option key={key} value={key}>{m.statusLabels[key]}</option>)}
              </select>
            </label>
            <label>{m.severity}
              <select className="native-select" value={query.severity ?? ""}
                onChange={e => update({ severity: e.target.value as DutyQueueQuery["severity"] || undefined })}>
                <option value="">{m.allSeverity}</option>
                {Object.entries(m.severityLabels).map(([key, label]) =>
                  <option key={key} value={key}>{label}</option>)}
              </select>
            </label>
            <form onSubmit={event => {
              event.preventDefault();
              const value = new FormData(event.currentTarget).get("owner");
              update({ owner: typeof value === "string" ? value.trim() || undefined : undefined });
            }}>
              <label>{m.owner}
                <input type="search" name="owner" defaultValue={query.owner} maxLength={512} placeholder={m.exactOwner} />
              </label>
              <Button size="sm" variant="outline" type="submit">{m.apply}</Button>
            </form>
          </>
        )}
      </div>
      <div className="duty-queue-scope">
        {query.mode === "all" && <strong className="duty-carry">{m.allHint}</strong>}
        {page?.window_start && page.window_end && (
          <span>
            <time dateTime={page.window_start}>{formatDateTime(page.window_start)}</time>{" – "}
            <time dateTime={page.window_end}>{formatDateTime(page.window_end)}</time>
          </span>
        )}
        <span>{timeZone}</span>
        {query.resource && <span>{query.resource}</span>}
        {query.mode === "calendar" && <span>{m.dayHint}</span>}
        {(query.mode === "absolute" || query.mode === "calendar") && <span>{m.fixedHint}</span>}
      </div>
    </>
  );
}

export function DutyGroups({ state, queue, home }: Props) {
  const scope = useWorkspaceScope();
  const m = useDutyMessages();
  const page = queue.page;
  const { query } = state;
  const root: Selection = { query, day: state.day, carry: false };
  const inbox: Selection = { query: { ...query, view: "incidents" }, day: state.day, carry: false };
  const link = (target: Selection) => ({ pathname: "/incidents", search: dutySearch(scope, target, false) });
  const groups = page?.counts ?? [];
  return (
    <nav className="duty-groups" aria-label={m.moreGroups}>
      {!home && state.group && <Link className="table-link" to={link(root)}>{m.allGroups}</Link>}
      {groups.map(group => {
        const selected = group.group === state.group && group.carry_over === state.carry;
        const target = { ...state, group: group.group, carry: group.carry_over };
        const handle = group.first_cursor;
        const text = <>{m.groups[group.group]} {group.carry_over && <em>{m.carry}</em>} <b>{group.total}</b></>;
        return !handle || selected
          ? <span key={group.group + group.carry_over} aria-current={selected ? "page" : undefined}>{text}</span>
          : <Link key={group.group + group.carry_over} to={link(target)}
              onClick={() => queue.handoff(target, handle)}>{text}</Link>;
      })}
      {home && page?.next_cursor && (
        <Link to={link(root)} onClick={() => queue.handoff(root, page.first_cursor)}>{m.overview} →</Link>
      )}
      {page && (home || query.view === "overview") && (
        <Link to={link(inbox)} onClick={() => queue.handoff(inbox, page.incidents_cursor)}>{m.inbox} →</Link>
      )}
      {groups.some(group => group.carry_over) && <small>{m.carryHint}</small>}
    </nav>
  );
}
