export const activityEvent = 'rocketmq-dashboard:webmcp-activity';

export type ToolOutcome = 'registered' | 'registration_failed' | 'succeeded' | 'failed' |
  'invalid_input' | 'cancelled' | 'truncated';

export interface ToolActivity {
  readonly tool: string;
  readonly outcome: ToolOutcome;
  readonly timestamp: number;
  readonly elapsedMs?: number;
  readonly argsSummary?: Readonly<Record<string, string>>;
}

const maxEntries = 20;
export const toolNamePattern = /^[a-z][a-z0-9_]{0,29}$/;
let activitySession = 0;
let activities: readonly ToolActivity[] = Object.freeze([]);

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
  argsSummary?: Readonly<Record<string, string>>
) {
  if (!toolNamePattern.test(tool)) return;
  // Tools explicitly select which names to report. Keep raw input and free-form text out of the log.
  const summary = Object.entries(argsSummary ?? {}).filter(([key, value]) =>
    /^[a-z][a-zA-Z0-9]{0,29}$/.test(key) &&
    typeof value === 'string' && /^[a-zA-Z0-9_%.-]{1,128}$/.test(value)
  );
  const entry: ToolActivity = Object.freeze({
    tool,
    outcome,
    timestamp: Date.now(),
    ...(elapsedMs !== undefined && Number.isFinite(elapsedMs) && elapsedMs >= 0 && { elapsedMs }),
    ...(summary.length > 0 && { argsSummary: Object.freeze(Object.fromEntries(summary.slice(0, 5))) })
  });

  activities = Object.freeze([...activities.slice(1 - maxEntries), entry]);
  window.dispatchEvent(new CustomEvent(activityEvent, { detail: entry }));
}

export function clearActivity() {
  activitySession += 1;
  activities = Object.freeze([]);
}
