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

export async function registerPageTool(
  context: NativeModelContext,
  definition: PageToolDefinition,
  registration: AbortSignal,
  expiresAt: number | undefined,
) {
  const { name, description, read, unavailableMessage, untrustedContentHint } = definition;
  await context.registerTool({
    name,
    description,
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: untrustedContentHint ? { readOnlyHint: true, untrustedContentHint: true } : { readOnlyHint: true },
    async execute(input, { signal }) {
      requireEmptyObject(input);
      const active = AbortSignal.any([registration, signal]);
      function checkAccess() {
        active.throwIfAborted();
        if (expiresAt !== undefined && Date.now() >= expiresAt * 1000) {
          throw new Error("The page session has expired.");
        }
      }
      checkAccess();
      let onAbort: (() => void) | undefined;
      try {
        const result = await new Promise<object>((resolve, reject) => {
          // A transport may ignore abort or never settle. Release this call immediately.
          onAbort = () => reject(active.reason);
          active.addEventListener("abort", onAbort, { once: true });
          Promise.resolve(read(active)).then(resolve, reject);
        });
        checkAccess();
        return result;
      } catch {
        checkAccess();
        throw new Error(unavailableMessage ?? "The scoped page summary is unavailable.");
      } finally {
        if (onAbort) active.removeEventListener("abort", onAbort);
      }
    },
  }, { signal: registration });
}
