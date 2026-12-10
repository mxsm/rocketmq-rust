const maxItems = 25;
const maxOutputBytes = 16 * 1024;
const encoder = new TextEncoder();

type JsonObject = { [key: string]: Json };
type Json = null | boolean | number | string | Json[] | JsonObject;

export interface BoundedOutput {
  data: Json;
  hasMore: boolean;
  nextCursor: string | null;
}

export function bounded(
  data: unknown,
  { hasMore = false, nextCursor = null }: { hasMore?: boolean; nextCursor?: string | null } = {},
  envelope: Record<string, unknown> = {}
): BoundedOutput {
  // Clone through JSON once so getters and serialization cannot change the final byte count.
  const serialized = JSON.stringify(data);
  const snapshot: Json = serialized === undefined ? null : JSON.parse(serialized);
  const lists: Json[][] = [];

  function capLists(value: Json) {
    if (Array.isArray(value)) {
      if (value.length > maxItems) {
        value.length = maxItems;
        hasMore = true;
        nextCursor = null;
      }
      lists.push(value);
      value.forEach(capLists);
    } else if (value !== null && typeof value === 'object') {
      Object.values(value).forEach(capLists);
    }
  }

  capLists(snapshot);
  const result = { data: snapshot, hasMore, nextCursor };
  // Lists are in preorder. Trim trailing siblings before trimming a parent.
  lists.reverse();
  while (encoder.encode(JSON.stringify({ ...envelope, ...result })).byteLength > maxOutputBytes) {
    const tail = lists.find((list) => list.length > 0);
    result.hasMore = true;
    result.nextCursor = null;
    if (!tail) {
      result.data = null;
      break;
    }
    tail.pop();
  }
  return result;
}

export function cursorPage<T>(items: readonly T[], cursor: string | null | undefined, limit = maxItems) {
  let offset = 0;
  if (cursor !== null && cursor !== undefined) {
    if (!/^[A-Za-z0-9+/]{1,24}={0,2}$/.test(cursor)) return undefined;
    let decoded: string;
    try {
      decoded = atob(cursor);
    } catch {
      return undefined;
    }
    if (!/^(0|[1-9][0-9]*)$/.test(decoded) || btoa(decoded) !== cursor) return undefined;
    offset = Number(decoded);
    if (!Number.isSafeInteger(offset) || offset > items.length) return undefined;
  }
  if (!Number.isInteger(limit) || limit < 1 || limit > maxItems) return undefined;
  const page = items.slice(offset, offset + limit);
  const end = offset + page.length;
  const hasMore = end < items.length;
  return { items: page, hasMore, nextCursor: hasMore ? btoa(String(end)) : null };
}

export function untrustedText(value: string, maxBytes: number) {
  const bytes = encoder.encode(value);
  // Dropping an incomplete trailing character preserves valid UTF-8 without exceeding the limit.
  const preview = new TextDecoder().decode(bytes.subarray(0, Math.max(0, maxBytes)), { stream: true });
  const previewBytes = encoder.encode(preview).byteLength;
  return { bytes: bytes.byteLength, preview, previewBytes, untrusted: true as const };
}
