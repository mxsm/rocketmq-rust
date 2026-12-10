import { expect, it, vi } from 'vitest';
import { getActivity } from '../activity/activity-store';
import { dashboardPageContext } from '../page-context';
import { readTools } from './index';
import { toolHarness } from './tool-test-support';

// RocketMQ topic and group names may contain `|`, as in ^[%|a-zA-Z0-9_-]+$.
const topic = 'orders|eu';
const group = 'billing|eu';

function lastActivity() {
  const activity = getActivity();
  return activity[activity.length - 1];
}

it.each([
  ['get_topic', { topic, sections: ['info'] }, topic],
  ['get_metric_history', { kind: 'topic', topic, date: '2026-12-01' }, topic],
  ['list_producers', { topic, producerGroup: group }, group],
  ['query_messages', { topic }, topic],
  ['get_message', { topic, messageId: 'AC110001' }, topic],
  ['get_message_trace', { topic, messageId: 'AC110001', traceTopic: 'trace|eu' }, 'trace|eu'],
  ['query_dlq_messages', { consumerGroup: group }, group],
  ['get_consumer_group', { group, sections: ['progress'], topic }, group],
  ['get_consumer_client', { group, clientId: 'worker' }, group],
  ['list_topics', { search: 'ers|e' }, null],
  ['list_consumer_groups', { search: 'ing|e' }, null]
] as const)('accepts RocketMQ names containing a pipe in %s', async (tool, args, requestedName) => {
  const harness = await toolHarness(readTools);
  const result = await harness.invoke(tool, args);
  expect(result).not.toMatchObject({ error: { code: 'INVALID_ARGUMENT' } });
  expect(harness.fetch).toHaveBeenCalled();
  if (requestedName !== null) {
    const requested = harness.fetch.mock.calls.map(([path]) => decodeURIComponent(path));
    expect(requested.some((path) => path.includes(requestedName))).toBe(true);
  }
});

it('opens a detail page and records a pipe in the activity summary and page context', async () => {
  const navigate = vi.fn();
  const harness = await toolHarness(readTools, {}, navigate);
  expect(await harness.invoke('open_page', { page: 'topic_detail', target: topic }))
    .toMatchObject({ ok: true, data: { opened: '/topics/orders%7Ceu' } });
  expect(navigate).toHaveBeenCalledWith('/topics/orders%7Ceu');
  expect(lastActivity()).toMatchObject({ tool: 'open_page', outcome: 'succeeded' });

  await harness.invoke('get_topic', { topic, sections: ['info'] });
  expect(lastActivity()).toMatchObject({ tool: 'get_topic', argsSummary: { topic } });
  expect(dashboardPageContext({ pathname: '/topics/orders%7Ceu', search: '' }))
    .toMatchObject({ name: 'topic_detail', params: { topic } });
});
