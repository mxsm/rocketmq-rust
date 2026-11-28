import type { RolloutDomain } from "./rollout";

export type ToolOutcome = "registered" | "registration_failed" | "succeeded" | "cancelled" | "invalid_input" | "denied" | "unavailable" | "truncated";
const counts = new Map<string, number>();

/** Local diagnostics only. Names and outcomes come from application code, never from a tool call. */
export function recordActivity(domain: RolloutDomain, tool: string, outcome: ToolOutcome, elapsedMs?: number) {
  const key = `${domain}/${tool}/${outcome}`;
  const count = (counts.get(key) ?? 0) + 1;
  counts.set(key, count);
  window.dispatchEvent(new CustomEvent("rocketmq-sre:webmcp-activity", {
    detail: { domain, tool, outcome, count, ...(elapsedMs === undefined ? {} : { elapsedMs: Math.round(elapsedMs) }) },
  }));
}
