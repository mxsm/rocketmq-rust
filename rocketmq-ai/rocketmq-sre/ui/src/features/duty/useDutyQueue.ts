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
async function readPage(read: Reader, state: Selection, signal: AbortSignal, cursor?: string, compare = false) {
  const { query, group, carry } = state;
  let page = await read({ ...query, cursor, ...(compare && { compare }) }, signal);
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
  const following = state.query.mode === "follow" && !cursor && !state.group && !state.query.history;
  const frozen = state.query.mode === "follow" && !following && !state.query.history;
  const compareCursor = useRef<string | undefined>(undefined);
  useEffect(() => { dutyVisits.delete(key); }, [dutyVisits, key]);

  const fetch = useCallback(async (signal: AbortSignal, handle?: string, compare = false, preserve?: string) => {
    try {
      const target = preserve ? { ...state, query: { ...state.query, preserve_cursor: preserve } } : state;
      return await readPage(read, target, signal, handle, compare);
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
    if (blocked) throw blocked;
    if (expiry && Date.parse(expiry) <= Date.now()) {
      throw new ApiError(409, "duty_snapshot_expired", "The duty snapshot expired.");
    }
    // A frozen page is checked without consuming another slot in the
    // three-snapshot quota. The server never returns the live differences.
    const compare = compareCursor.current;
    const page = await fetch(signal, compare ?? cursor, !!compare);
    signal.throwIfAborted();
    if (compare && (page.has_updates === undefined || page.observed_at !== lastRead.current)) {
      throw new ApiError(400, "compare_unsupported", "Frozen comparison unavailable.");
    }
    if (frozen) compareCursor.current = cursor ?? page.first_cursor;
    established.current = true;
    lastRead.current = page.observed_at;
    return page;
  }, [fetch, cursor, expiry, blocked, frozen]);
  const resource = useAsyncResource(load);
  const error = blocked ?? resource.error;
  const missing = !cursor && !state.group && !established.current &&
    error instanceof ApiError && [404, 405].includes(error.status);
  const until = resource.data?.expires_at ?? expiry;
  const now = useDeadlineClock([until]);
  const expired = !!until && Date.parse(until) <= now;
  const page = blocked || expired || (error instanceof ApiError && error.status === 409) ? undefined : resource.data;
  const compareUnsupported = frozen && !!compareCursor.current &&
    error instanceof ApiError && [400, 404, 405].includes(error.status);
  // Wait for initial admission before subscribing. Early events must never
  // cancel the first read or start a second one in parallel.
  const reconcile = !!resource.data && !blocked && !compareUnsupported &&
    (following || (frozen && !expired));
  useWorkflowProgress(reconcile ? state.query.cluster_id : "", resource.reload, { reconcile: true });

  // A live tool read is independent of polling. Keep the displayed page
  // eligible for pagination even after repeated new tool snapshots.
  const preserve = following ? page?.first_cursor : undefined;
  const toolFetch = useCallback(async (signal: AbortSignal, handle?: string) => {
    try {
      return await fetch(signal, handle, false, preserve);
    } catch (error) {
      signal.throwIfAborted();
      // Older servers reject the new parameter. Reauthorize the visible
      // page without allocating a slot or claiming a newer watermark.
      if (!preserve || !(error instanceof ApiError) || error.status !== 400 || error.code !== "invalid_request") {
        throw error;
      }
      return fetch(signal, preserve);
    }
  }, [fetch, preserve]);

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
      compareCursor.current = undefined;
      setVisit({ cursors, expires: page.expires_at, observed: page.observed_at });
    }
  };
  const next = page?.next_cursor;
  return {
    key, page, fetch: toolFetch, error, expired, missing, following, compareUnsupported, loading: resource.loading,
    updates: frozen && page?.has_updates === true,
    observed: lastRead.current,
    index: stack.length || 1,
    previous: stack.length > 1 ? () => move(stack.slice(0, -1)) : undefined,
    next: next && !stack.includes(next) ? () => move([...stack, next]) : undefined,
    rememberDetail: () => remember(key, stack),
    handoff: (target: Selection, handle: string) => {
      remember(key, stack);
      remember(visitKey(false, target), [handle]);
    },
    // A live first-page tool gets its own watermark. Fixed and paginated
    // reads reauthorize the visible page rather than silently jumping back.
    cursor: following ? undefined : cursor ?? page?.first_cursor,
  };
}

export type DutyQueueState = ReturnType<typeof useDutyQueue>;
