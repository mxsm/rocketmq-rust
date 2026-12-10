import { expect, it, vi } from 'vitest';
import { readTools } from './index';
import { toolHarness } from './tool-test-support';

it('projects audit attribution and returns the real storage cursor without a channel filter', async () => {
  const cursor = '250,00000000-0000-0000-0000-000000000001';
  const path = '/api/audit/events?action=topic.delete&outcome=failed&startMs=100&endMs=300&cursor=' +
    encodeURIComponent(cursor) + '&limit=2';
  const nextCursor = cursor.replace('250', '200');
  const event = { createdAtMs: 200, actor: 'admin', action: 'topic.delete', resourceType: 'topic',
    resourceName: 'Orders', outcome: 'failed' };
  const harness = await toolHarness(readTools, { [path]: {
    events: [
      { ...event, eventId: 'private', detail: { channel: 'webmcp', tool: 'get_message', secret: 'private' } },
      { ...event, resourceName: 'https://private.example', detail: null }
    ],
    nextCursor
  } });
  const result = await harness.invoke('list_audit_events', {
    action: 'topic.delete', outcome: 'failed', begin: 100, end: 300, cursor, limit: 2
  });
  expect(result).toMatchObject({ ok: true, hasMore: true, nextCursor });
  expect(result).toHaveProperty('data', { events: [
    { ...event, channel: 'webmcp', tool: 'get_message' },
    { ...event, resourceName: null, channel: null, tool: null }
  ] });
  expect(await harness.invoke('list_audit_events', { channel: 'webmcp' }))
    .toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  harness.expectRequests('list_audit_events', [path]);
});

it('evaluates a relative window at tool invocation', async () => {
  const now = vi.spyOn(Date, 'now').mockReturnValue(2_000_000);
  try {
    const path = '/api/audit/events?startMs=1100000&endMs=2000000&limit=25';
    const harness = await toolHarness(readTools, { [path]: { events: [], nextCursor: null } });
    expect(await harness.invoke('list_audit_events', { range: 'last_15m' }))
      .toMatchObject({ ok: true, hasMore: false, nextCursor: null, data: { events: [] } });
    harness.expectRequests('list_audit_events', [path]);
  } finally {
    now.mockRestore();
  }
});
