import { toolNamePattern } from '../activity/activity-store';
import type { DiscoveredTool, ModelContextTool, NativeModelContext } from '../model-context';

export class FakeModelContext implements NativeModelContext {
  private readonly tools = new Map<string, ModelContextTool>();

  async registerTool(tool: ModelContextTool, { signal }: { signal: AbortSignal }) {
    if (!toolNamePattern.test(tool.name) || this.tools.has(tool.name)) {
      throw new DOMException('The tool cannot be registered.', 'InvalidStateError');
    }
    if (signal.aborted) return;
    this.tools.set(tool.name, tool);
    signal.addEventListener('abort', () => this.tools.delete(tool.name), { once: true });
  }

  async getTools(): Promise<DiscoveredTool[]> {
    return [...this.tools.values()].map(({ execute: _execute, ...metadata }) => JSON.parse(JSON.stringify(metadata)));
  }

  async executeTool(tool: DiscoveredTool, input: object) {
    return JSON.stringify(await this.invoke(tool.name, input));
  }

  async invoke(name: string, input: unknown, signal = new AbortController().signal) {
    const tool = this.tools.get(name);
    if (!tool) throw new DOMException('Tool is unavailable.', 'InvalidStateError');
    return JSON.parse(JSON.stringify(await tool.execute(input, { signal })));
  }
}
