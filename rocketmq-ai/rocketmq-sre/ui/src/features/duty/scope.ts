import { dutyGroups } from "@/api/dutyQueue";
import type { DutyQueueCount, DutyQueuePage, DutyQueueQuery, DutyQueueRow } from "@/api/types";
import { projectWorkspaceSearch, resourcePath, type WorkspaceScope } from "@/context/workspaceScope";

export type DutyVisit = {
  cursors: string[];
  expires: string;
  observed: string;
};

export type Selection = {
  query: DutyQueueQuery;
  group?: DutyQueueCount["group"];
  carry: boolean;
  day?: string;
};

export const activeStatuses = ["new", "collecting", "diagnosing", "needs_evidence", "monitoring"] as const;
export const terminalStatuses = ["resolved", "escalated"] as const;
export const severities = ["critical", "error", "warning", "info"] as const;

function oneOf<T extends string>(values: readonly T[], value: string | null): value is T {
  return values.some(v => v === value);
}

// Resolve the first instant of each local day independently. A civil day
// need not contain exactly 24 hours in the operator's selected time zone.
export function calendarBounds(day: string, timeZone: string) {
  const utc = Date.parse(day + "T00:00:00Z");
  if (!Number.isFinite(utc) || new Date(utc).toISOString().slice(0, 10) !== day) return;
  const formatter = new Intl.DateTimeFormat("sv-SE", {
    timeZone, year: "numeric", month: "2-digit", day: "2-digit",
  });
  const boundary = (date: number) => {
    const key = new Date(date).toISOString().slice(0, 10);
    let low = date - 86_400_000;
    let high = date + 86_400_000;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      if (formatter.format(middle) < key) low = middle + 1;
      else high = middle;
    }
    return new Date(low).toISOString();
  };
  const from = boundary(utc);
  const to = boundary(utc + 86_400_000);
  if (from < to && formatter.format(new Date(from)) === day) return { from, to };
}

export function selection(scope: WorkspaceScope, search: string, home: boolean, timeZone: string): Selection | undefined {
  const params = new URLSearchParams(search);
  for (const key of params.keys()) {
    if (key.startsWith("duty_") && params.getAll(key).length !== 1) return;
  }
  const explicit = params.has("window_start") || params.has("window_end");
  const mode = params.get("duty_mode") ?? (explicit ? "absolute" : "follow");
  const view = home ? "overview" : params.get("duty_view") ?? "incidents";
  if (!oneOf(["all", "absolute", "follow", "calendar"] as const, mode) ||
    !oneOf(["overview", "incidents"] as const, view)) return;
  const history = params.get("duty_history");
  const carry = home ? null : params.get("duty_carry");
  const group = home ? null : params.get("duty_group");
  const severity = params.get("duty_severity");
  const owner = params.get("duty_owner");
  const status = params.get("duty_status");
  const day = params.get("duty_day");
  const statuses: readonly DutyQueueRow["status"][] = history === "1" ? terminalStatuses : activeStatuses;
  if ((history !== null && history !== "1") || (carry !== null && (carry !== "1" || !group || history)) ||
    (group !== null && (!oneOf(dutyGroups, group) || (group === "history") !== !!history)) ||
    (severity !== null && !oneOf(severities, severity)) ||
    (status !== null && !oneOf(statuses, status)) ||
    (owner !== null && (!owner.trim() || owner.length > 512 || owner.trim() !== owner))) return;
  const query: DutyQueueQuery = {
    cluster_id: scope.clusterId, view, mode, history: !!history,
    resource: scope.resourceKind === "cluster" ? undefined : resourcePath(scope),
    owner: owner ?? undefined, severity: severity ?? undefined, status: status ?? undefined,
  };
  if (mode === "calendar") {
    const bounds = day && calendarBounds(day, timeZone);
    if (!bounds) return;
    Object.assign(query, bounds);
  } else if (mode === "absolute") {
    if (!explicit) return;
    query.from = scope.window.start;
    query.to = scope.window.end;
  }
  return { query, group: group ?? undefined, carry: !!carry, day: day ?? undefined };
}

export function dutySearch(scope: WorkspaceScope, state: Selection, home: boolean) {
  const params = new URLSearchParams(projectWorkspaceSearch("", scope));
  const { query, group, carry, day } = state;
  params.set("duty_mode", query.mode);
  if (query.mode === "calendar" && day) params.set("duty_day", day);
  if (!home) {
    params.set("duty_view", query.view);
    if (group) params.set("duty_group", group);
    if (carry) params.set("duty_carry", "1");
  }
  if (query.history) params.set("duty_history", "1");
  if (query.severity) params.set("duty_severity", query.severity);
  if (query.status) params.set("duty_status", query.status);
  if (query.owner) params.set("duty_owner", query.owner);
  return "?" + params;
}

export function detailSearch(scope: WorkspaceScope, page: DutyQueuePage, row: DutyQueueRow) {
  // All-dates has no lower bound. Anchor the detour on the selected
  // observation and queue watermark, never on the browser clock.
  const end = page.window_end ?? page.observed_at;
  const start = page.window_start ?? new Date(Math.min(Date.parse(row.updated_at), Date.parse(end) - 86_400_000)).toISOString();
  return projectWorkspaceSearch("", { ...scope, window: { start, end } });
}

export function visitKey(home: boolean, state: Selection) {
  const { cluster_id, view, mode, history, from, to, owner, severity, status, resource } = state.query;
  return JSON.stringify([home, cluster_id, view, mode, history, from, to, owner, severity, status, resource, state.group, state.carry]);
}
