import type { NativeModelContext } from './model-context';

export function nativeModelContext(): NativeModelContext | undefined {
  if (!window.isSecureContext) return undefined;
  const context = document.modelContext;
  return typeof context?.registerTool === 'function' ? context : undefined;
}
