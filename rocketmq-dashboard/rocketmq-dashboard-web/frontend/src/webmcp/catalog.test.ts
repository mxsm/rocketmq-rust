import { expect, it } from 'vitest';
import { readTools } from './catalog';
import type { JsonSchema } from './schema';

function verifyParameters(schema: JsonSchema) {
  if (schema.description !== undefined) {
    expect(schema.description).toMatch(/^[\x20-\x7e]{1,150}$/);
  }
  if (schema.items) verifyParameters(schema.items);
  for (const [name, field] of Object.entries(schema.properties ?? {})) {
    expect(name).toMatch(/^[a-z][a-zA-Z0-9]{0,29}$/);
    verifyParameters(field);
  }
}

it('keeps every published tool within WebMCP schema and text budgets', () => {
  const names = readTools.map((tool) => tool.name);
  expect(names).toContain('get_dashboard_context');
  expect(new Set(names).size).toBe(names.length);
  for (const tool of readTools) {
    expect(tool.name).toMatch(/^[a-z][a-z0-9_]{0,29}$/);
    expect(tool.description).toMatch(/^[\x20-\x7e]{1,500}$/);
    expect(tool.inputSchema).toMatchObject({ type: 'object', additionalProperties: false });
    expect(tool.annotations?.consequentialHint).toBeFalsy();
    verifyParameters(tool.inputSchema);
  }
});
