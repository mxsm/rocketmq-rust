import { useCallback, useEffect, useRef, useState } from "react";

import { ApiError, type SreApi } from "@/api/client";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useDeadlineClock } from "@/hooks/useDeadlineClock";
import { useWorkflowProgress } from "@/hooks/useWorkflowProgress";

import { visitKey, type Selection } from "./scope";

type Reader = NonNullable<SreApi["listDutyQueue"]>;

function denied(error: unknown) {
  return error instanceof ApiError && [401, 403].includes(error.status);
}

// A deep link contains only reconstructible filters. Resolve a group
// against a fresh root if this browser no longer has a live handoff.
async function readPage(read: Reader, state: Selection, signal: AbortSignal, cursor?: string) {
  const { query, group, carry } = state;
  let page = await read({ ...query, cursor }, signal);
  signal.throwIfAborted();
  if (!cursor && group) {
    const partition = page.counts.find(c => c.group === group && c.carry_over === carry);
    if (!partition?.first_cursor) {
      throw new ApiError(409, partition ? "duty_group_truncated" : "duty_group_empty", "Group unavailable.");
    }
    page = await read({ ...query, cursor: partition.first_cursor }, signal);
    signal.throwIfAborted();
  }
  if (group && page.items.some(row => row.group !== group || row.carry_over !== carry)) {
    throw new ApiError(409, "duty_query_mismatch", "Inconsistent duty partition.");
  }
  return page;
}

export function useDutyQueue(read: Reader, state: Selection, home: boolean) {
  const { dutyVisits } = useWorkspaceScope();
  const key = visitKey(home, state);
  const [visit, setVisit] = useState(() => dutyVisits.get(key));
  const [blocked, setBlocked] = useState<ApiError>();
  const established = useRef(false);
  const lastRead = useRef(visit?.observed);
  const cursor = visit?.cursors.at(-1);
  const expiry = visit?.expires;
  useEffect(() => { dutyVisits.delete(key); }, [dutyVisits, key]);

  const fetch = useCallback(async (signal: AbortSignal, handle?: string) => {
    try {
      return await readPage(read, state, signal, handle);
    } catch (error) {
      signal.throwIfAborted();
      if (error instanceof ApiError && (denied(error) || error.status === 409)) {
        if (denied(error)) dutyVisits.clear();
        setBlocked(error);
      }
      throw error;
    }
  }, [read, state, dutyVisits]);

  const load = useCallback(async (signal: AbortSignal) => {
    if (expiry && Date.parse(expiry) <= Date.now()) {
      throw new ApiError(409, "duty_snapshot_expired", "The duty snapshot expired.");
    }
    const page = await fetch(signal, cursor);
    signal.throwIfAborted();
    established.current = true;
    lastRead.current = page.observed_at;
    return page;
  }, [fetch, cursor, expiry]);
  const resource = useAsyncResource(load);
  const error = blocked ?? resource.error;
  const missing = !cursor && !state.group && !established.current &&
    error instanceof ApiError && [404, 405].includes(error.status);
  const until = resource.data?.expires_at ?? expiry;
  const now = useDeadlineClock([until]);
  const expired = !!until && Date.parse(until) <= now;
  const page = blocked || expired || (error instanceof ApiError && error.status === 409) ? undefined : resource.data;
  const following = state.query.mode === "follow" && !cursor && !state.group && !state.query.history;
  useWorkflowProgress(!error && !expired && following ? state.query.cluster_id : "", resource.reload);

  const stack = visit?.cursors ?? (page ? [page.first_cursor] : []);
  const remember = (target: string, cursors: string[]) => {
    if (!page) return;
    // Browser history and deep links never contain a cursor or any row data.
    // Limit even these transient return paths to the server's snapshot quota.
    if (!dutyVisits.has(target) && dutyVisits.size >= 3) {
      const oldest = dutyVisits.keys().next().value;
      if (oldest) dutyVisits.delete(oldest);
    }
    dutyVisits.set(target, { cursors, expires: page.expires_at, observed: page.observed_at });
  };
  const move = (cursors: string[]) => {
    if (page && cursors.length) {
      setVisit({ cursors, expires: page.expires_at, observed: page.observed_at });
    }
  };
  const next = page?.next_cursor;
  return {
    key, page, fetch, error, expired, missing, following, loading: resource.loading,
    observed: lastRead.current,
    index: stack.length || 1,
    previous: stack.length > 1 ? () => move(stack.slice(0, -1)) : undefined,
    next: next && !stack.includes(next) ? () => move([...stack, next]) : undefined,
    rememberDetail: () => remember(key, stack),
    handoff: (target: Selection, handle: string) => {
      remember(key, stack);
      remember(visitKey(false, target), [handle]);
    },
    cursor: cursor ?? page?.first_cursor,
  };
}

export type DutyQueueState = ReturnType<typeof useDutyQueue>;
