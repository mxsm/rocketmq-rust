import { ApiError } from "@/api/client";
import type { ToolOutcome } from "./activity";
import type { PageToolDefinition } from "./contracts";

export interface NativePageTool {
  name: string;
  description: string;
  inputSchema: {
    type: "object";
    properties: Record<string, never>;
    additionalProperties: false;
  };
  annotations: { readOnlyHint: true; untrustedContentHint?: boolean };
  execute(input: unknown, options: { signal: AbortSignal }): Promise<object>;
}

interface NativeModelContext {
  registerTool(tool: NativePageTool, options: { signal: AbortSignal }): Promise<void>;
}

export function nativeModelContext(): NativeModelContext | undefined {
  if (!window.isSecureContext) return undefined;
  const context = (document as Document & { modelContext?: NativeModelContext }).modelContext;
  return typeof context?.registerTool === "function" ? context : undefined;
}

function requireEmptyObject(input: unknown) {
  if (typeof input !== "object" || input === null || Array.isArray(input) ||
      (Object.getPrototypeOf(input) !== Object.prototype && Object.getPrototypeOf(input) !== null) ||
      Reflect.ownKeys(input).length !== 0) {
    throw new Error("This tool accepts an empty object.");
  }
}

function isScopeDenial(error: unknown) {
  return error instanceof ApiError && (error.status === 401 || error.status === 403 ||
    ["unauthorized_scope", "cluster_not_allowed", "scope_denied", "scope_mismatch"].includes(error.code));
}

export async function registerPageTool(
  context: NativeModelContext,
  definition: PageToolDefinition,
  registration: AbortSignal,
  expiresAt: number | undefined,
  permitted: () => boolean,
  report: (outcome: ToolOutcome, elapsedMs: number) => void,
) {
  const { name, description, read, unavailableMessage, untrustedContentHint } = definition;
  await context.registerTool({
    name,
    description,
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: untrustedContentHint ? { readOnlyHint: true, untrustedContentHint: true } : { readOnlyHint: true },
    async execute(input, { signal }) {
      const start = performance.now();
      try {
        requireEmptyObject(input);
      } catch (error) {
        report("invalid_input", performance.now() - start);
        throw error;
      }
      const active = AbortSignal.any([registration, signal]);
      const expired = () => expiresAt !== undefined && Date.now() >= expiresAt * 1000;
      function checkAccess() {
        if (active.aborted) throw new DOMException("The page tool call was cancelled.", "AbortError");
        if (!permitted()) throw new DOMException("The page tool is disabled.", "AbortError");
        if (expired()) {
          throw new Error("The page session has expired.");
        }
      }
      let onAbort: (() => void) | undefined;
      try {
        checkAccess();
        const result = await new Promise<object>((resolve, reject) => {
          // A transport may ignore abort or never settle. Release this call immediately.
          onAbort = () => reject(active.reason);
          active.addEventListener("abort", onAbort, { once: true });
          Promise.resolve(read(active)).then(resolve, reject);
        });
        checkAccess();
        report("succeeded", performance.now() - start);
        return result;
      } catch (error) {
        const denied = expired() || isScopeDenial(error);
        const outcome = active.aborted || !permitted() ? "cancelled" : denied ? "denied" : "unavailable";
        report(outcome, performance.now() - start);
        checkAccess();
        const message = denied ? "Access to the current page scope is denied." :
          unavailableMessage ?? "The scoped page summary is unavailable.";
        // eslint-disable-next-line preserve-caught-error -- A browser caller must not receive the upstream response via Error.cause.
        throw new Error(message);
      } finally {
        if (onAbort) active.removeEventListener("abort", onAbort);
      }
    },
  }, { signal: registration });
}
