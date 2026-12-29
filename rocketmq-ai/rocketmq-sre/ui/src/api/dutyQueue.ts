import type { DutyQueuePage, DutyQueueQuery, DutyQueueRow } from "./types";

export const dutyGroups = [
  "critical_unacked", "ack_overdue", "resolve_overdue", "unacked", "needs_evidence", "other", "history",
] as const satisfies readonly DutyQueueRow["group"][];

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const handle = (s: unknown) => typeof s === "string" && s.startsWith("dq1.") && uuid.test(s.slice(4));
const time = (s: unknown) => typeof s === "string" && Number.isFinite(Date.parse(s));

/** Explicit allowlist. Scope and pagination never come from a URL parameter bag. */
export function dutyQueryParameters(query: DutyQueueQuery) {
  const { cluster_id, view, mode, history, from, to, resource, owner, severity, status, cursor, limit } = query;
  const fixed = mode === "absolute" || mode === "calendar";
  if ((query.compare && (!cursor || mode !== "follow")) ||
    (query.preserve_cursor !== undefined &&
      (!handle(query.preserve_cursor) || cursor !== undefined || mode !== "follow" || history)) ||
    (cursor !== undefined && !handle(cursor)) ||
    (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 200)) ||
    (fixed ? !time(from) || !time(to) : from !== undefined || to !== undefined)) return;
  return {
    cluster_id, view, mode, history: String(history), from, to, resource, owner, severity, status,
    cursor, limit: limit?.toString(), compare: query.compare ? "true" : undefined,
    preserve_cursor: query.preserve_cursor,
  };
}

export function validDutyPage(page: DutyQueuePage, query: DutyQueueQuery) {
  if (page?.schema_version !== "rocketmq-sre.duty-queue.v1" ||
    page.cluster_id !== query.cluster_id || page.view !== query.view ||
    page.mode !== query.mode || page.history !== query.history ||
    !time(page.observed_at) || !time(page.expires_at) ||
    Date.parse(page.expires_at) < Date.parse(page.observed_at) ||
    !handle(page.first_cursor) || !handle(page.incidents_cursor) ||
    (page.next_cursor !== null && !handle(page.next_cursor)) ||
    (page.has_updates !== undefined && typeof page.has_updates !== "boolean") ||
    typeof page.partial !== "boolean" || !Array.isArray(page.warnings) ||
    !Array.isArray(page.counts) || !Array.isArray(page.items) ||
    page.items.length > (query.limit ?? (page.view === "overview" ? 8 : 50))) return false;
  if (page.mode === "all") {
    if (page.window_start !== null || page.window_end !== null) return false;
  } else if (!page.window_start || !page.window_end || !time(page.window_start) || !time(page.window_end) ||
    (query.from && Date.parse(page.window_start) !== Date.parse(query.from)) ||
    (query.to && Date.parse(page.window_end) !== Date.parse(query.to))) return false;
  return page.counts.every(c => c && dutyGroups.includes(c.group) &&
    Number.isSafeInteger(c.total) && c.total >= 0 && typeof c.carry_over === "boolean" &&
    (c.first_cursor === null || handle(c.first_cursor))) &&
    page.items.every(row => row && uuid.test(row.id) && dutyGroups.includes(row.group) &&
      (row.kind === "incident" || (page.view === "overview" && row.kind === "investigation")) &&
      typeof row.carry_over === "boolean" && typeof row.title === "string" && typeof row.status === "string" &&
      (row.owner === null || typeof row.owner === "string") &&
      (row.resource === null || typeof row.resource === "string") &&
      (row.diagnosis_summary == null || Array.isArray(row.diagnosis_summary.source_gaps)) && time(row.updated_at));
}
