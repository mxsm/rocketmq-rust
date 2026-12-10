import { expect, it } from 'vitest';
import { readTools } from './index';
import { toolHarness } from './tool-test-support';

const groupPath = '/api/consumers/orders';
const ns = '?mode=nameServer';
const item = {
  rawGroupName: 'orders', displayGroupName: 'Orders', category: 'NORMAL', connectionCount: 2,
  consumeTps: 5, diffTotal: 10, consumeType: 'PUSH', messageModel: 'CLUSTERING',
  brokerNames: ['private.example']
};
const summary = {
  group: 'orders', category: 'NORMAL', connectionCount: 2, consumeTps: 5, diffTotal: 10,
  consumeType: 'PUSH', messageModel: 'CLUSTERING'
};

it('filters and pages the consumer list, with lag, TPS and alphabetical sorting', async () => {
  const path = '/api/consumers' + ns;
  const harness = await toolHarness(readTools, { [path]: { items: [
    item, { ...item, rawGroupName: 'alerts', consumeTps: 80, diffTotal: 8 },
    { ...item, rawGroupName: 'a-empty', diffTotal: 0 },
    { ...item, rawGroupName: '%SYS%test', category: 'SYSTEM', diffTotal: 100 }
  ] } });
  const tool = 'list_consumer_groups';
  const result = await harness.invoke(tool, { limit: 1, onlyLagging: true });
  expect(result).toMatchObject({ ok: true, hasMore: true, nextCursor: btoa('1') });
  expect(result).toHaveProperty('data', { items: [summary], total: 2 });
  expect(await harness.invoke(tool, { limit: 1, onlyLagging: true, cursor: btoa('1') }))
    .toMatchObject({ hasMore: false, nextCursor: null, data: { items: [{ group: 'alerts' }] } });
  expect(await harness.invoke(tool, { sortBy: 'tps', limit: 1 }))
    .toMatchObject({ data: { items: [{ group: 'alerts' }], total: 3 } });
  expect(await harness.invoke(tool, { sortBy: 'name', search: 'ORD', onlyLagging: true }))
    .toMatchObject({ data: { items: [{ group: 'alerts' }, { group: 'orders' }], total: 2 } });
  expect(await harness.invoke(tool, { includeSystem: true, limit: 1 }))
    .toMatchObject({ data: { items: [{ group: '%SYS%test' }], total: 4 } });
  expect(await harness.invoke(tool, { cursor: btoa('9') }))
    .toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  harness.expectRequests(tool, Array<string>(6).fill(path));
});

it('requests default group sections and projects a single topic with its ten largest queues', async () => {
  const queues = Array.from({ length: 12 }, (_, index) => ({
    brokerName: 'broker', queueId: index, diffTotal: index, brokerOffset: 100, consumerOffset: 100 - index,
    lastTimestamp: 25, clientInfo: 'private'
  }));
  const summaryPath = groupPath + ns;
  const progressPath = groupPath + '/progress' + ns;
  const harness = await toolHarness(readTools, {
    [summaryPath]: { ...item, ...summary },
    [progressPath]: { topics: [
      { topic: 'Other', diffTotal: 800, lastTimestamp: 25, queues: [] },
      { topic: 'Orders', diffTotal: 66, lastTimestamp: 25, queues }
    ] }
  });
  const response = await harness.invoke('get_consumer_group', { group: 'orders', topic: 'Orders' });
  expect(response).toHaveProperty('data', {
    summary, progress: {
      topicCount: 1, totalDiff: 66, topics: [{ topic: 'Orders', diffTotal: 66, lastTimestamp: 25,
        queues: queues.slice(2).reverse().map(({ clientInfo: _client, ...queue }) => queue) }]
    }
  });
  harness.expectRequests('get_consumer_group', [summaryPath, progressPath]);
});

it('requests explicitly selected connections, configuration and monitoring using proxy scope', async () => {
  const proxyScope = '?mode=proxy&proxyAddress=127.0.0.1%3A8081';
  const connections = groupPath + '/connections' + proxyScope;
  const config = groupPath + '/config' + proxyScope;
  const monitor = '/api/monitors/consumers?environmentId=local';
  const connection = { clientId: 'client', clientAddr: 'client:5000', language: 'RUST', version: 3 };
  const harness = await toolHarness(readTools, {
    [connections]: { connections: [{ ...connection, capabilities: {} }] },
    [config]: { effective: { retryMaxTimes: 3, credential: 'private' }, inconsistentFields: ['retryMaxTimes'],
      targets: [{ brokerAddress: 'secret' }] },
    [monitor]: [{ consumerGroup: 'other', maxDiffTotal: 1, minCount: 1 },
      { consumerGroup: 'orders', maxDiffTotal: 499, minCount: 2, revision: 3 }]
  }, undefined, { currentProxyAddr: '127.0.0.1:8081' });
  const response = await harness.invoke('get_consumer_group', {
    group: 'orders', sections: ['connections', 'config', 'monitor'], scope: 'proxy'
  });
  expect(response).toHaveProperty('data', {
    connections: [connection],
    config: { effective: { retryMaxTimes: 3, groupRetryPolicyJson: null }, inconsistentFields: ['retryMaxTimes'] },
    monitor: { maxDiffTotal: 499, minCount: 2 }
  });
  harness.expectRequests('get_consumer_group', [connections, config, monitor]);
});

it('projects allowed runtime properties and queue totals without jstack', async () => {
  const clientId = '127.0.0.1@1234';
  const path = groupPath + '/clients/127.0.0.1%401234/running-info' + ns;
  const queues = Array.from({ length: 12 }, (_, index) => ({
    topic: 'Orders', brokerName: 'broker', queueId: index, cachedMessageCount: index,
    cachedMessageSizeInMib: 2, commitOffset: 1, dropped: false, lastConsumeTimestamp: 3
  }));
  const harness = await toolHarness(readTools, { [path]: {
    subscriptions: [{ topic: 'Orders', subString: '*', expressionType: 'TAG', internal: 'private' }],
    processQueues: queues,
    properties: [
      { key: 'PROP_CONSUME_TYPE', value: 'PUSH' }, { key: 'PROP_NAMESERVER_ADDR', value: 'private:9876' },
      { key: 'PROP_CLIENT_VERSION', value: 'https://private.example' }, { key: 'key', value: 'secret' }
    ],
    jstack: 'private thread',
    truncated: true
  } });
  const result = await harness.invoke('get_consumer_client', { group: 'orders', clientId });
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result).toHaveProperty('data', {
    subscriptions: [{ topic: 'Orders', subString: '*', expressionType: 'TAG' }],
    processQueues: { queueCount: 12, cachedMessageCount: 66, cachedMessageSizeInMib: 24, topQueues: queues.slice(2).reverse() },
    properties: [{ key: 'PROP_CONSUME_TYPE', value: 'PUSH' }]
  });
  harness.expectRequests('get_consumer_client', [path]);
});

it.each([
  ['list_consumer_groups', {}], ['get_consumer_group', { group: 'orders' }],
  ['get_consumer_client', { group: 'orders', clientId: 'client' }]
])('requires a configured proxy for %s', async (tool, args) => {
  const harness = await toolHarness(readTools);
  expect(await harness.invoke(tool, { ...args, scope: 'proxy' }))
    .toMatchObject({ ok: false, error: { code: 'PROXY_NOT_CONFIGURED' } });
  expect(harness.fetch).not.toHaveBeenCalled();
});

it.each(['.', '..', '.\n', '..\n'])('rejects unsafe consumer path segments %j without a request', async (segment) => {
  const harness = await toolHarness(readTools);
  for (const [tool, args] of [
    ['get_consumer_group', { group: segment, sections: ['config'] }],
    ['get_consumer_client', { group: segment, clientId: 'worker' }],
    ['get_consumer_client', { group: 'orders', clientId: segment }]
  ] as const) {
    expect(await harness.invoke(tool, args)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  }
  expect(harness.fetch).not.toHaveBeenCalled();
});

it('keeps dotted group and client names and encodes a literal percent escape once', async () => {
  const group = 'orders..eu';
  const summaryPath = '/api/consumers/orders..eu?mode=nameServer';
  const clientPath = '/api/consumers/orders..eu/clients/%252e/running-info?mode=nameServer';
  const harness = await toolHarness(readTools, {
    [summaryPath]: { ...summary, group },
    [clientPath]: { subscriptions: [], processQueues: [], properties: [], truncated: false }
  });
  expect(await harness.invoke('get_consumer_group', { group, sections: ['summary'] })).toMatchObject({ ok: true });
  expect(await harness.invoke('get_consumer_client', { group, clientId: '%2e' })).toMatchObject({ ok: true });
  expect(harness.fetch.mock.calls.map(([path]) => new URL(path, 'https://dashboard.invalid').pathname))
    .toEqual(['/api/consumers/orders..eu', '/api/consumers/orders..eu/clients/%252e/running-info']);
});
