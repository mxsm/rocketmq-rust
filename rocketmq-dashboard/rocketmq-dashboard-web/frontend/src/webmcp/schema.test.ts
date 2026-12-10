import { describe, expect, it } from 'vitest';
import { array, boolean, integer, object, string } from './schema';

describe('WebMCP input schemas', () => {
  const input = object({
    target: string({ maxLength: 4, pattern: '^[A-Z]+$', enum: ['TOP', 'DLQ'], description: 'Target kind.' }),
    limit: integer({ min: 1, max: 25 }),
    includeSystem: boolean(),
    tags: array(string({ maxLength: 2 }), { maxItems: 2 }),
    details: object({ visible: boolean() }, ['visible'])
  }, ['target']);

  it('publishes the same constraints it validates', () => {
    expect(JSON.parse(JSON.stringify(input.jsonSchema))).toEqual({
      type: 'object',
      additionalProperties: false,
      required: ['target'],
      properties: {
        target: { type: 'string', maxLength: 4, pattern: '^[A-Z]+$', enum: ['TOP', 'DLQ'], description: 'Target kind.' },
        limit: { type: 'integer', minimum: 1, maximum: 25 },
        includeSystem: { type: 'boolean' },
        tags: { type: 'array', items: { type: 'string', maxLength: 2 }, maxItems: 2 },
        details: { type: 'object', additionalProperties: false, required: ['visible'], properties: { visible: { type: 'boolean' } } }
      }
    });
    expect(input.accepts({ target: 'DLQ', limit: 25, includeSystem: false, tags: ['😀😀'], details: { visible: true } })).toBe(true);
  });

  it.each([
    {}, null, [], { target: 'TOPIC' }, { target: 'ABC' }, { target: 'dlq' },
    { target: 'TOP', limit: 1.5 }, { target: 'TOP', limit: '1' }, { target: 'TOP', limit: 26 },
    { target: 'TOP', includeSystem: 'false' }, { target: 'TOP', tags: Array(1) },
    { target: 'TOP', tags: ['a', 'b', 'c'] }, { target: 'TOP', tags: ['😀😀😀'] },
    { target: 'TOP', other: true }, { target: 'TOP', details: {} },
    { target: 'TOP', details: { visible: true, hidden: true } }, Object.create({ target: 'TOP' })
  ])('rejects values outside the published constraints (%j)', (value) => {
    expect(input.accepts(value)).toBe(false);
  });
});
