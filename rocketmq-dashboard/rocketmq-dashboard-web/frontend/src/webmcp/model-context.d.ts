import type { JsonSchema } from './schema';

export interface ToolAnnotations {
  readOnlyHint?: boolean;
  untrustedContentHint?: boolean;
  consequentialHint?: boolean;
}

export interface DiscoveredTool {
  name: string;
  title?: string;
  description: string;
  inputSchema: JsonSchema;
  annotations?: ToolAnnotations;
}

export interface ModelContextTool extends DiscoveredTool {
  execute(input: unknown, options: { signal: AbortSignal }): Promise<object>;
}

export interface NativeModelContext {
  registerTool(tool: ModelContextTool, options: { signal: AbortSignal }): void | Promise<void>;
  getTools(): Promise<DiscoveredTool[]>;
  executeTool(tool: DiscoveredTool, input: object): Promise<string>;
  waitForToolsUntil?(ready: Promise<unknown>): void;
}

declare global {
  interface Document {
    readonly modelContext?: NativeModelContext;
  }
}
