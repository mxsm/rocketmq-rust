/** Only page code can provide this reader. It must return an allowlisted projection. */
export interface PageToolDefinition {
  name: string;
  description: string;
  bindingKey: string | undefined;
  read: (signal: AbortSignal) => object | Promise<object>;
  /** Only explicitly versioned tools accept an optional result version. */
  readV2?: (signal: AbortSignal) => object | Promise<object>;
  unavailableMessage?: string;
  untrustedContentHint?: boolean;
}

const MAX_ROWS = 25;
const MAX_BYTES = 16 * 1024;
const encoder = new TextEncoder();

/** Preserve list order and metadata, and signal truncation separately from incomplete evidence. */
export function boundedSnapshot(snapshot: object, onTruncate: () => void): object {
  const result: Record<string, unknown> = {};
  const lists: unknown[][] = [];
  let truncated = false;
  for (const [key, value] of Object.entries(snapshot)) {
    if (Array.isArray(value)) {
      const prefix = value.slice(0, MAX_ROWS);
      lists.push(prefix);
      result[key] = prefix;
      truncated ||= prefix.length < value.length;
    } else {
      result[key] = value;
    }
  }
  if (truncated) result.has_more = true;
  lists.reverse();
  while (encoder.encode(JSON.stringify(result)).byteLength > MAX_BYTES) {
    const tail = lists.find((items) => items.length > 0);
    if (!tail) throw new Error("The page summary exceeds the output limit.");
    tail.pop();
    result.has_more = true;
    truncated = true;
  }
  if (truncated) onTruncate();
  return result;
}
