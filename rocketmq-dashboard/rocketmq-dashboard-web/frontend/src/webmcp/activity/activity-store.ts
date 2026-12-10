export const activityEvent = 'rocketmq-dashboard:webmcp-activity';

export type CallOutcome = 'succeeded' | 'failed' | 'invalid_input' | 'cancelled' | 'truncated';
export type ToolOutcome = 'registered' | 'registration_failed' | CallOutcome;

export interface ToolActivity<Outcome extends ToolOutcome = ToolOutcome> {
  readonly tool: string;
  readonly outcome: Outcome;
  readonly timestamp: number;
  readonly elapsedMs?: number;
  readonly argsSummary?: Readonly<Record<string, string>>;
}

const maxEntries = 20;
export const toolNamePattern = /^[a-z][a-z0-9_]{0,29}$/;
let activitySession = 0;
let activities: readonly ToolActivity[] = Object.freeze([]);

interface RunningCall {
  readonly id: number;
  readonly tool: string;
  readonly argsSummary?: ToolActivity['argsSummary'];
}

interface CallActivity {
  readonly running: readonly RunningCall[];
  readonly completed: readonly ToolActivity<CallOutcome>[];
  readonly announcements: readonly Pick<RunningCall, 'id' | 'tool'>[];
}

let nextCallId = 0;
let calls: CallActivity = { running: [], completed: [], announcements: [] };
const listeners = new Set<() => void>();

function publishCalls(snapshot: CallActivity) {
  calls = snapshot;
  listeners.forEach((notify) => notify());
}

export function subscribeToCalls(notify: () => void) {
  listeners.add(notify);
  return () => { listeners.delete(notify); };
}

export function getCalls() {
  return calls;
}

export function currentActivitySession() {
  return activitySession;
}

export function getActivity(): readonly ToolActivity[] {
  return activities;
}

export function recordActivity(
  tool: string,
  outcome: ToolOutcome,
  elapsedMs?: number,
  argsSummary?: ToolActivity['argsSummary'],
  call?: RunningCall
) {
  if (!toolNamePattern.test(tool)) return;
  const summary = call?.argsSummary ?? safeSummary(argsSummary);
  const entry: ToolActivity = Object.freeze({
    tool,
    outcome,
    timestamp: Date.now(),
    ...(elapsedMs !== undefined && Number.isFinite(elapsedMs) && elapsedMs >= 0 && { elapsedMs }),
    ...(summary && { argsSummary: summary })
  });

  activities = Object.freeze([...activities.slice(1 - maxEntries), entry]);
  if (outcome !== 'registered' && outcome !== 'registration_failed') {
    publishCalls({
      ...calls,
      running: call ? calls.running.filter(({ id }) => id !== call.id) : calls.running,
      completed: [...calls.completed.slice(1 - maxEntries), { ...entry, outcome }]
    });
  }
  window.dispatchEvent(new CustomEvent(activityEvent, { detail: entry }));
}

export function startCall(tool: string, argsSummary?: ToolActivity['argsSummary']) {
  if (!toolNamePattern.test(tool)) return;
  const announcement = { id: ++nextCallId, tool };
  const call = Object.freeze({ ...announcement, argsSummary: safeSummary(argsSummary) });
  publishCalls({
    ...calls,
    running: [...calls.running, call],
    announcements: [...calls.announcements.slice(1 - maxEntries), announcement]
  });
  return call;
}

export function clearActivity() {
  activitySession += 1;
  activities = Object.freeze([]);
  publishCalls({ running: [], completed: [], announcements: [] });
}

function safeSummary(argsSummary: ToolActivity['argsSummary']) {
  // Only explicitly selected names pass through to the activity UI and log.
  const entries = Object.entries(argsSummary ?? {}).filter(([key, value]) =>
    /^[a-z][a-zA-Z0-9]{0,29}$/.test(key) &&
    typeof value === 'string' && /^[a-zA-Z0-9_%|.-]{1,128}$/.test(value)
  );
  return entries.length ? Object.freeze(Object.fromEntries(entries.slice(0, 5))) : undefined;
}
