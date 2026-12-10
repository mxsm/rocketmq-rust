import { expect, it } from 'vitest';
import { getActivity } from '../activity/activity-store';
import type { TopicInfo } from '../../types/topic';
import { topicTools } from './topics';
import { notFound, notFoundResult, toolHarness } from './tool-test-support';

const listPath = '/api/topics';
const detailPath = '/api/topics/%25RETRY%25orders';

function topicRow(topic: string, category = 'NORMAL'): TopicInfo {
  return {
    topic, messageType: 'NORMAL', perm: 6, readQueueCount: 8, writeQueueCount: 8, clusters: ['east'],
    order: false, brokerName: 'broker-a', brokers: ['broker-a'], systemTopic: category === 'SYSTEM', category
  };
}

function listed({ topic, messageType, perm, readQueueCount, writeQueueCount, clusters, order }: TopicInfo) {
  return { topic, messageType, perm, readQueueCount, writeQueueCount, clusters, order };
}

it('uses case-insensitive search and canonical name order to page filtered topic projections', async () => {
  const eligible = ['Orders_a', 'orders_b', 'orders_c'].map((name) => topicRow(name));
  const harness = await toolHarness(topicTools, { [listPath]: {
    items: [
      eligible[2], topicRow('x-order'), eligible[0], eligible[1], topicRow('orders_sys', 'SYSTEM'),
      topicRow('%RETRY%orders', 'RETRY'), topicRow('%DLQ%orders', 'DLQ')
    ],
    total: 7, targets: ['extra']
  } });
  const params = { search: 'OrDeRs', type: 'normal', limit: 2 };
  const first = await harness.invoke('list_topics', params);
  expect(first).toMatchObject({ ok: true, hasMore: true, nextCursor: btoa('2') });
  expect(first.data).toEqual({ items: eligible.slice(0, 2).map(listed), total: 3 });
  const second = await harness.invoke('list_topics', { ...params, cursor: first.nextCursor });
  expect(second).toMatchObject({ ok: true, hasMore: false, nextCursor: null });
  expect(second.data).toEqual({ items: [listed(eligible[2])], total: 3 });
  harness.expectRequests('list_topics', [listPath, listPath]);
});

it.each([
  [{}, ['%DLQ%orders', '%RETRY%orders', 'orders']],
  [{ type: 'retry' }, ['%RETRY%orders']],
  [{ type: 'dlq' }, ['%DLQ%orders']],
  [{ type: 'system' }, ['orders_sys']],
  [{ includeSystem: true }, ['%DLQ%orders', '%RETRY%orders', 'orders', 'orders_sys']]
])('applies topic category and system filters %j', async (input, names) => {
  const items = [topicRow('orders'), topicRow('orders_sys', 'SYSTEM'), topicRow('%RETRY%orders', 'RETRY'), topicRow('%DLQ%orders', 'DLQ')];
  const harness = await toolHarness(topicTools, { [listPath]: { items, total: 4 } });
  const result = await harness.invoke('list_topics', input);
  expect(result.data).toEqual({ total: names.length, items: names.map((name) => listed(items.find((item) => item.topic === name)!)) });
  harness.expectRequests('list_topics', [listPath]);
});

it.each([{ limit: 0 }, { limit: 26 }, { limit: 1.5 }, { cursor: 'bogus!' }, { type: 'all' }])(
  'rejects invalid topic filters %j without an API call', async (input) => {
    const harness = await toolHarness(topicTools);
    expect(await harness.invoke('list_topics', input)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
    expect(harness.fetch).not.toHaveBeenCalled();
  }
);

it.each([btoa('5'), btoa('01'), btoa('x')])('rejects invalid or out-of-range topic cursors %s', async (cursor) => {
  const harness = await toolHarness(topicTools, { [listPath]: { items: [topicRow('orders')], total: 1 } });
  expect(await harness.invoke('list_topics', { cursor })).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
});

it('keeps a usable topic cursor when projected pages hit the UTF-8 budget', async () => {
  const cluster = 'あ'.repeat(125);
  const items = Array.from({ length: 15 }, (_, i) => ({
    ...topicRow('topic' + String(i).padStart(2, '0')), clusters: Array.from({ length: 12 }, (_, j) => cluster + j)
  }));
  const harness = await toolHarness(topicTools, { [listPath]: { items, total: items.length } });
  const result = await harness.invoke('list_topics', {});
  const count = result.data.items.length;
  expect(count).toBeGreaterThan(0);
  expect(count).toBeLessThan(items.length);
  expect(result).toMatchObject({ ok: true, hasMore: true, nextCursor: btoa(String(count)) });
  expect(new TextEncoder().encode(JSON.stringify(result)).length).toBeLessThanOrEqual(16 * 1024);
  const second = await harness.invoke('list_topics', { cursor: result.nextCursor });
  expect(second.data.items[0]).toEqual(listed(items[count]));
});

const name = '%RETRY%orders';
const info = topicRow(name, 'RETRY');
const offsets = Array.from({ length: 15 }, (_, i) => ({
  brokerName: 'broker-a', queueId: i, minOffset: 0, maxOffset: i, lastUpdateTimestamp: i + 1000
}));
const summary = { queueCount: offsets.length, totalMessageCount: 105, totalMinOffset: 0, totalMaxOffset: 105 };
const consumer = { consumerGroup: 'cg-a', totalDiff: 25, consumeTps: 7 };

it('projects the default info, stats and consumer sections with ten highest max offsets', async () => {
  const harness = await toolHarness(topicTools, {
    [detailPath]: { ...info, extra: 2 },
    [detailPath + '/stats']: { ...summary, topic: name, offsets: offsets.map((offset) => ({ ...offset, extra: 2 })) },
    [detailPath + '/consumers']: { items: [{ ...consumer, inflightDiff: 99 }] }
  });
  const result = await harness.invoke('get_topic', { topic: name });
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result.data).toEqual({
    info, stats: { ...summary, offsets: offsets.slice(-10).reverse() }, consumers: [consumer]
  });
  expect(getActivity().slice(-1)[0]?.argsSummary).toEqual({ topic: name });
  harness.expectRequests('get_topic', [detailPath, detailPath + '/stats', detailPath + '/consumers']);
});

it('fetches only the requested route and config, including inconsistent fields', async () => {
  const broker = { brokerName: 'broker-a', brokerAddrs: ['localhost:10911'] };
  const queues = [{ brokerName: 'broker-a', readQueueNums: 8, writeQueueNums: 8, perm: 6 }];
  const config = {
    topicName: name, brokerName: 'broker-a', clusterName: 'east', brokerNameList: ['broker-a'],
    clusterNameList: ['east'], readQueueNums: 8, writeQueueNums: 8, perm: 6, order: false,
    messageType: 'NORMAL', attributes: { '+message.type': 'NORMAL' }, inconsistentFields: ['perm']
  };
  const harness = await toolHarness(topicTools, {
    [detailPath + '/route']: { topic: name, brokers: [{ ...broker, extra: 1 }], queues, extra: 1 },
    [detailPath + '/config']: { ...config, extra: 1 }
  });
  const result = await harness.invoke('get_topic', { topic: name, sections: ['route', 'config'] });
  expect(result).toMatchObject({ ok: true });
  expect(result.data).toEqual({ route: { topic: name, brokers: [broker], queues }, config });
  harness.expectRequests('get_topic', [detailPath + '/route', detailPath + '/config']);
});

it.each([{}, { topic: '..' }, { topic: name, sections: ['private'] }])('rejects invalid topic detail input %j', async (input) => {
  const harness = await toolHarness(topicTools);
  expect(await harness.invoke('get_topic', input)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  expect(harness.fetch).not.toHaveBeenCalled();
});

it.each([
  ['list_topics', {}, listPath], ['get_topic', { topic: name, sections: ['info'] }, detailPath]
] as const)('%s provides the NOT_FOUND hint', async (tool, input, path) => {
  const harness = await toolHarness(topicTools, { [path]: notFound() });
  expect(await harness.invoke(tool, input)).toMatchObject(notFoundResult);
  harness.expectRequests(tool, [path]);
});
