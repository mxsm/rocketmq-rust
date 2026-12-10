import { describe, expect, it } from 'vitest';
import { bounded, cursorPage, untrustedText } from './output';

describe('WebMCP output bounds', () => {
  it('limits lists, including nested lists, to 25 items', () => {
    const data = { values: Array.from({ length: 30 }, (_, i) => i), nested: { values: Array(26).fill(0) } };
    const result = bounded(data);
    expect(result).toEqual({
      data: { values: data.values.slice(0, 25), nested: { values: data.nested.values.slice(0, 25) } },
      hasMore: true,
      nextCursor: null
    });
    expect(data.values).toHaveLength(30);
  });

  it('uses serialized UTF-8 bytes, including success envelope overhead', () => {
    const envelope = { ok: true, environment: { id: 'local' } };
    const result = bounded(['😀'.repeat(3_000), '😀'.repeat(3_000)], { nextCursor: 'Mg==' }, envelope);
    expect(result.data).toHaveLength(1);
    expect(result).toMatchObject({ hasMore: true, nextCursor: null });
    expect(new TextEncoder().encode(JSON.stringify({ ...envelope, ...result })).length).toBeLessThanOrEqual(16_384);
    expect(bounded('😀'.repeat(5_000))).toEqual({ data: null, hasMore: true, nextCursor: null });
  });

  it('pages in order using only canonical base64 offsets', () => {
    const items = [1, 2, 3, 4, 5];
    const first = cursorPage(items, null, 2);
    expect(first).toEqual({ items: [1, 2], hasMore: true, nextCursor: 'Mg==' });
    expect(cursorPage(items, first?.nextCursor, 3)).toEqual({ items: [3, 4, 5], hasMore: false, nextCursor: null });
    for (const invalid of ['', 'bad!', 'Mg', btoa('-1'), btoa('03'), btoa('9999999999999999'), btoa('6')]) {
      expect(cursorPage(items, invalid)).toBeUndefined();
    }
    expect(cursorPage(items, null, 26)).toBeUndefined();
  });

  it('limits the preview at a character boundary and marks untrusted content', () => {
    expect(untrustedText('a😀b', 4)).toEqual({ bytes: 6, preview: 'a', previewBytes: 1, untrusted: true });
    expect(untrustedText('a😀b', 5)).toEqual({ bytes: 6, preview: 'a😀', previewBytes: 5, untrusted: true });
  });
});
