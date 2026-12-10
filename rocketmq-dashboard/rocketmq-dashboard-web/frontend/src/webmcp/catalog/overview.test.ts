import { expect, it } from 'vitest';
import { overviewTools } from './overview';
import { notFound, notFoundResult, toolHarness } from './tool-test-support';

const overviewPath = '/api/dashboard/overview';
const currentPath = '/api/dashboard/topic-current';
const topologyPath = '/api/topology?mode=nameServer&skipSystem=true';
const inputs = {
  brokerCount: 1, topicCount: 19, consumerGroupCount: 3, producerCount: 2, messageBacklog: 102, systemStatus: 'UP'
};

it('projects the overview and returns the ten topics with the highest message totals', async () => {
  const topTopics = Array.from({ length: 14 }, (_, index) => ({
    topic: 't' + index, totalMsg: index, inTps: index + 1, outTps: index + 2
  }));
  const harness = await toolHarness(overviewTools, {
    [overviewPath]: { ...inputs, currentNamesrv: 'omitted.invalid:9876' },
    [currentPath]: { topTopics, totalTopics: 19 }
  });
  const result = await harness.invoke('get_cluster_overview', {});
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result.data).toEqual({
    ...inputs,
    topTopics: topTopics.slice(-10).reverse().map(({ topic, inTps, outTps }) => ({ topic, inTps, outTps }))
  });
  harness.expectRequests('get_cluster_overview', [overviewPath, currentPath]);
});

it('projects the topology and keeps metadata about failed sources without raw errors', async () => {
  const totals = { producerGroups: 3, consumerGroups: 5, messageBacklog: 400 };
  const broker = { brokerName: 'broker-a', masterAddress: 'localhost:10911', inSyncSlaveCount: 1 };
  const cluster = { clusterName: 'default', produceTps: 7, consumeTps: 11 };
  const server = { address: 'localhost:9876', current: true, status: 'available' };
  const controller = { address: 'localhost:9878', status: 'available', leader: true };
  const failed = { source: 'producers', status: 'failed', durationMs: 100, code: 'UNAVAILABLE' };
  const harness = await toolHarness(overviewTools, {
    [topologyPath]: {
      generatedAt: 10,
      totals: { ...totals, extra: true },
      clusters: [{
        ...cluster, extra: true,
        brokers: [{ ...broker, slaveAddresses: ['localhost:10912', 'localhost:10913'], replicas: [{}] }]
      }],
      nameServers: [{ ...server, checkedAt: 10 }],
      controllers: [{ ...controller, leaderId: 'internal-id' }],
      sources: [{ ...failed, status: 'ok' }, { ...failed, message: 'postgres://hidden' }],
      producers: [{ producerGroup: 'omitted' }]
    }
  });
  const result = await harness.invoke('get_topology', {});
  expect(result.ok).toBe(true);
  expect(result.data).toEqual({
    totals, clusters: [{ ...cluster, brokers: [{ ...broker, slaveCount: 2 }] }],
    nameServers: [server], controllers: [controller], sources: [failed]
  });
  harness.expectRequests('get_topology', [topologyPath]);
});

it('samples the complete attributed topic history and preserves both endpoints', async () => {
  const points = Array.from({ length: 100 }, (_, index) => ({ timestamp: 1000 + index, value: index * 2, hidden: true }));
  const path = '/api/dashboard/topics/history?date=2026-01-10&topicName=%25RETRY%25orders';
  const series = { metric: 'topicThroughput', date: '2026-01-10', collected: true };
  const harness = await toolHarness(overviewTools, {
    [path]: { ...series, points: points.slice(0, 40), nextCursor: 'next' },
    [path + '&cursor=next']: {
      ...series, points: points.slice(40), topicName: '%RETRY%orders', nextCursor: null,
      health: { connectivity: 'available', backend: 'postgres', recentError: 'omitted' }
    }
  });
  const result = await harness.invoke('get_metric_history', { kind: 'topic', date: '2026-01-10', topic: '%RETRY%orders' });
  expect(result).toMatchObject({ ok: true, hasMore: true, nextCursor: null });
  expect(result.data).toEqual({
    ...series, health: { connectivity: 'available' },
    points: Array.from({ length: 25 }, (_, i) => Math.round(i * 99 / 24)).map((i) => [1000 + i, i * 2])
  });
  harness.expectRequests('get_metric_history', [path, path + '&cursor=next']);
});

it('defaults broker history to the local day and leaves short series intact', async () => {
  const date = new Date().toLocaleDateString('sv-SE');
  const path = '/api/dashboard/brokers/history?date=' + date;
  const harness = await toolHarness(overviewTools, { [path]: {
    metric: 'brokerThroughput', date, collected: true, points: [{ timestamp: 5, value: 9 }]
  } });
  const result = await harness.invoke('get_metric_history', { kind: 'broker' });
  expect(result).toMatchObject({ ok: true, hasMore: false, data: {
    metric: 'brokerThroughput', date, collected: true, points: [[5, 9]]
  } });
  harness.expectRequests('get_metric_history', [path]);
});

it.each([
  {}, { kind: 'topic' }, { kind: 'queue' }, { kind: 'broker', date: '2025-02-29' },
  { kind: 'topic', topic: 'https://example.invalid/' }
])('rejects invalid history arguments %j before making requests', async (input) => {
  const harness = await toolHarness(overviewTools);
  expect(await harness.invoke('get_metric_history', input)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  expect(harness.fetch).not.toHaveBeenCalled();
});

it.each([
  ['get_cluster_overview', {}, [overviewPath, currentPath]],
  ['get_topology', {}, [topologyPath]],
  ['get_metric_history', { kind: 'broker', date: '2026-01-10' }, ['/api/dashboard/brokers/history?date=2026-01-10']]
] as const)('%s maps a NOT_FOUND response to the public error and hint', async (tool, args, paths) => {
  const harness = await toolHarness(overviewTools, Object.fromEntries(paths.map((path) => [path, notFound()])));
  const result = await harness.invoke(tool, args);
  expect(result).toMatchObject(notFoundResult);
  expect(JSON.stringify(result)).not.toContain('private backend detail');
  harness.expectRequests(tool, [...paths]);
});
