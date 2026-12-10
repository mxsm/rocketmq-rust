import { recordActivity, toolNamePattern } from './activity/activity-store';
import type { DashboardToolScope, ToolDefinition } from './define-tool';
import type { NativeModelContext } from './model-context';

export { nativeModelContext } from './native';

export function waitForToolsUntil(context: NativeModelContext, ready: Promise<unknown>) {
  context.waitForToolsUntil?.(ready);
}

export class ToolRegistry {
  private registration?: AbortController;

  constructor(private readonly context: NativeModelContext) {}

  async replaceAll(definitions: readonly ToolDefinition[], scope: () => DashboardToolScope | undefined) {
    const parent = this.registration;
    const registration = new AbortController();
    this.registration = registration;
    parent?.abort();

    let ready = false;
    const signal = registration.signal;
    try {
      await Promise.all(definitions.map(async (definition) => {
        if (signal.aborted) return;
        if (!toolNamePattern.test(definition.name)) throw new DOMException('Invalid tool name.', 'InvalidStateError');
        const tool = definition.bind(signal, () => ready ? scope() : undefined);
        await this.context.registerTool(tool, { signal });
      }));
      if (signal.aborted) return [];
      ready = true;
      for (const definition of definitions) {
        if (signal.aborted) return [];
        recordActivity(definition.name, 'registered');
      }
      return signal.aborted ? [] : definitions.map(({ name }) => name);
    } catch {
      if (!signal.aborted) {
        if (this.registration === registration) this.registration = undefined;
        registration.abort();
        for (const { name } of definitions) recordActivity(name, 'registration_failed');
      }
      return [];
    }
  }

  clear() {
    const active = this.registration;
    this.registration = undefined;
    active?.abort();
  }
}
