import { expect, test, type Page } from '@playwright/test';
import type { DiscoveredTool } from '../src/webmcp/model-context';
import {
  brokerName, clientId, clusterName, consumerPath, date, group, interceptDashboardApi,
  messageId, producerGroup, runningInfoPath, timestamp, topic, topicPath, type DashboardApiMock
} from './fixtures/dashboard-api';

const toolCases = [
  {
    name: 'get_dashboard_context', input: {}, paths: [],
    data: { user: { username: 'operator', role: 'admin' }, webmcpMode: 'read', page: { name: 'dashboard' } }
  },
  {
    name: 'get_topology', input: {}, paths: ['/api/topology'],
    data: { clusters: [{ clusterName, brokers: [{ brokerName, slaveCount: 0 }] }], totals: { messageBacklog: 73 } }
  },
  {
    name: 'get_metric_history', input: { kind: 'broker', date }, paths: ['/api/dashboard/brokers/history'],
    data: { date, metric: 'brokerCount', collected: true, points: [[timestamp, 1]] }
  },
  {
    name: 'list_brokers', input: { cluster: clusterName }, paths: ['/api/brokers'],
    data: { total: 1, items: [{ clusterName, brokerName, role: 'MASTER', produceTps: 35 }] }
  },
  {
    name: 'get_broker', input: { brokerName, sections: ['runtime', 'config'] },
    paths: [`/api/brokers/${brokerName}/runtime`, `/api/brokers/${brokerName}/config`],
    data: { runtime: { entries: { putTps: '35' } }, config: { entries: { brokerClusterName: clusterName } } }
  },
  {
    name: 'get_topic', input: { topic, sections: ['info'] }, paths: [topicPath],
    data: { info: { topic, readQueueCount: 4, writeQueueCount: 6, clusters: [clusterName] } }
  },
  {
    name: 'list_producers', input: { topic }, paths: ['/api/producers'],
    data: { items: [{ topic, producerGroup, connectionCount: 3 }] }
  },
  {
    name: 'list_consumer_groups', input: { onlyLagging: true }, paths: ['/api/consumers'],
    data: { total: 1, items: [{ group, diffTotal: 73 }] }
  },
  {
    name: 'get_consumer_client', input: { group, clientId }, paths: [runningInfoPath],
    data: { subscriptions: [{ topic, subString: '*' }], processQueues: { queueCount: 1, cachedMessageCount: 9 } }
  },
  {
    name: 'query_messages', input: { topic, begin: timestamp - 1, end: timestamp + 1 }, paths: ['/api/messages'],
    data: { items: [{ messageId, keys: 'checkout-123', queueOffset: 18 }] }
  },
  {
    name: 'get_message', input: { topic, messageId, includeBody: true, bodyPreviewBytes: 3 }, paths: ['/api/messages'],
    data: { messageId, body: { encoding: 'utf8', preview: 'pai', bytes: 4, previewBytes: 3, untrusted: true } }
  },
  {
    name: 'get_message_trace', input: { topic, messageId }, paths: [`/api/messages/${messageId}/trace`],
    data: { nodes: [{ nodeType: 'Pub', name: producerGroup, status: 'SUCCESS', timestamp }] }
  },
  {
    name: 'query_dlq_messages', input: { consumerGroup: group, begin: timestamp - 1, end: timestamp + 1 },
    paths: ['/api/messages/dlq'], data: { items: [{ messageId: 'DLQ-123', reconsumeTimes: 16 }] }
  },
  {
    name: 'list_audit_events', input: { begin: timestamp - 1, end: timestamp + 1 }, paths: ['/api/audit/events'],
    data: { events: [{ action: 'topic_create', resourceName: topic, outcome: 'succeeded', channel: 'ui' }] }
  }
];

const toolNames = [...toolCases.map(({ name }) => name), 'get_cluster_overview', 'open_page', 'list_topics', 'get_consumer_group'].sort();
const untrustedTools = ['get_message', 'query_dlq_messages'];

function discover(page: Page) {
  return page.evaluate(async () => (await document.modelContext!.getTools()).map(({ name, annotations }) => ({ name, annotations })));
}

async function waitForCatalog(page: Page) {
  await expect.poll(async () => (await discover(page)).map(({ name }) => name).sort()).toEqual(toolNames);
}

function execute<T>(page: Page, name: string, input: object): Promise<T> {
  return page.evaluate(async ({ name, input }) => {
    const context = document.modelContext!;
    const tool = (await context.getTools()).find((entry: DiscoveredTool) => entry.name === name);
    if (!tool) throw new Error(`Native tool unavailable: ${name}`);
    return JSON.parse(await context.executeTool(tool, input));
  }, { name, input });
}

function expectAgentRequests(api: DashboardApiMock, agentTool: string, paths: string[]) {
  expect(api.takeRequests().sort((a, b) => a.path.localeCompare(b.path))).toEqual(
    [...paths].sort((a, b) => a.localeCompare(b)).map((path) => ({ path, agentTool }))
  );
  expect(api.unexpected).toEqual([]);
}

function expectUiRequests(api: DashboardApiMock, paths: string[]) {
  const requests = api.takeRequests();
  expect(requests.map(({ path }) => path)).toEqual(expect.arrayContaining(paths));
  expect(requests.filter(({ agentTool }) => agentTool !== undefined)).toEqual([]);
  expect(api.unexpected).toEqual([]);
}

function metric(page: Page, label: string) {
  return page.getByRole('group', { name: new RegExp(`^${label}:`) }).locator('strong');
}

test('discovers and executes the full native catalog with attributed requests and matching UI data', async ({ page }) => {
  const api = await interceptDashboardApi(page);
  await page.goto('/dashboard');
  await expect(page.getByRole('heading', { name: 'Operations overview' })).toBeVisible();
  await waitForCatalog(page);
  expectUiRequests(api, ['/api/auth/session', '/api/config', '/api/dashboard/overview', '/api/dashboard/topic-current']);

  for (const { name, annotations } of await discover(page)) {
    // Chrome exposes omitted annotation flags as false.
    expect(annotations, name).toMatchObject({
      readOnlyHint: name !== 'open_page',
      untrustedContentHint: untrustedTools.includes(name),
      consequentialHint: false
    });
  }

  const activity = page.getByRole('region', { name: 'Agent activity' });
  await expect(activity).toHaveCount(0);
  await test.step('get_cluster_overview matches the rendered cluster metrics', async () => {
    const result = await execute<{
      ok: boolean;
      data: { brokerCount: number; topicCount: number; messageBacklog: number };
    }>(page, 'get_cluster_overview', {});
    expect(result).toMatchObject({
      ok: true,
      data: { brokerCount: 1, topicCount: 2, messageBacklog: 73, topTopics: [{ topic, inTps: 35, outTps: 31 }] }
    });
    expectAgentRequests(api, 'get_cluster_overview', ['/api/dashboard/overview', '/api/dashboard/topic-current']);
    await expect(metric(page, 'Brokers')).toHaveText(String(result.data.brokerCount));
    await expect(metric(page, 'Topics')).toHaveText(String(result.data.topicCount));
    await expect(metric(page, 'Backlog')).toHaveText(String(result.data.messageBacklog));
  });

  for (const { name, input, paths, data } of toolCases) {
    await test.step(name, async () => {
      const result = await execute(page, name, input);
      expect(result).toMatchObject({ ok: true, data });
      expectAgentRequests(api, name, paths);
    });
  }
  await expect(activity).toBeVisible();
  await activity.getByRole('button', { name: /^History/ }).click();
  await expect(activity.getByRole('list', { name: 'Agent call history' }).getByText('list_audit_events', { exact: true })).toBeVisible();

  await test.step('open_page navigates to a populated topic inventory', async () => {
    const result = await execute(page, 'open_page', { page: 'topics' });
    expect(result).toMatchObject({ ok: true, data: { opened: '/topics' } });
    await expect(page).toHaveURL(/\/topics$/);
    await expect(page.getByRole('row', { name: new RegExp(topic) })).toBeVisible();
    expectUiRequests(api, ['/api/topics']);
  });

  await test.step('list_topics matches the rendered topic count and queues', async () => {
    const result = await execute<{
      ok: boolean;
      data: { total: number; items: { topic: string; readQueueCount: number; writeQueueCount: number }[] };
    }>(page, 'list_topics', {});
    expect(result).toMatchObject({ ok: true, data: { total: 2 } });
    expect(result.data.items.map((item) => item.topic)).toEqual([topic, 'shipment-events']);
    expectAgentRequests(api, 'list_topics', ['/api/topics']);
    await expect(metric(page, 'Total topics')).toHaveText(String(result.data.total));
    for (const item of result.data.items) {
      const row = page.getByRole('row').filter({ has: page.getByText(item.topic, { exact: true }) });
      await expect(row.getByRole('cell', { name: `${item.readQueueCount} / ${item.writeQueueCount}`, exact: true })).toBeVisible();
    }
  });

  await test.step('get_consumer_group matches the consumer workspace metrics', async () => {
    await page.goto(`/consumers/${group}`);
    await expect(page.getByRole('heading', { name: group, exact: true })).toBeVisible();
    await expect(metric(page, 'Total lag')).toBeVisible();
    await waitForCatalog(page);
    expectUiRequests(api, [consumerPath, `${consumerPath}/progress`]);
    const result = await execute<{
      ok: boolean;
      data: { summary: { group: string; connectionCount: number }; progress: { totalDiff: number; topicCount: number } };
    }>(page, 'get_consumer_group', { group });
    expect(result).toMatchObject({
      ok: true, data: { summary: { group, connectionCount: 2 }, progress: { totalDiff: 73, topicCount: 1 } }
    });
    expectAgentRequests(api, 'get_consumer_group', [consumerPath, `${consumerPath}/progress`]);
    await expect(metric(page, 'Total lag')).toHaveText(String(result.data.progress.totalDiff));
    await expect(metric(page, 'Topics')).toHaveText(String(result.data.progress.topicCount));
    await expect(metric(page, 'Connections')).toHaveText(String(result.data.summary.connectionCount));
  });

  await activity.getByRole('button', { name: 'Stop agent operations' }).click();
  await expect(page.getByText('WebMCP stopped', { exact: true })).toBeVisible();
  await expect.poll(() => discover(page)).toEqual([]);
  expectUiRequests(api, []);
});

test('keeps the native catalog empty in off mode', async ({ page }) => {
  const api = await interceptDashboardApi(page, 'off');
  await page.goto('/dashboard');
  await expect(page.getByRole('heading', { name: 'Operations overview' })).toBeVisible();
  await expect(page.getByText('WebMCP off', { exact: true })).toBeVisible();
  expect(await discover(page)).toEqual([]);
  expectUiRequests(api, ['/api/config']);
});

test('unregisters native tools after a dashboard API returns 401', async ({ page }) => {
  const api = await interceptDashboardApi(page);
  await page.goto('/dashboard');
  await expect(page.getByRole('heading', { name: 'Operations overview' })).toBeVisible();
  await waitForCatalog(page);
  api.expireSession();
  const expired = page.waitForResponse((response) => response.url().endsWith('/api/topics') && response.status() === 401);
  await page.getByRole('link', { name: 'Topic', exact: true }).click();
  await expired;
  await expect(page).toHaveURL(/\/login$/);
  await expect.poll(() => discover(page)).toEqual([]);
  expectUiRequests(api, ['/api/topics']);
});

test('returns the structured backend NOT_FOUND error', async ({ page }) => {
  const api = await interceptDashboardApi(page);
  await page.goto('/dashboard');
  await expect(page.getByRole('heading', { name: 'Operations overview' })).toBeVisible();
  await waitForCatalog(page);
  expectUiRequests(api, ['/api/config']);
  const result = await execute(page, 'get_topic', { topic: 'missing-topic', sections: ['info'] });
  expect(result).toMatchObject({ ok: false, error: { code: 'NOT_FOUND', retryable: false } });
  expectAgentRequests(api, 'get_topic', ['/api/topics/missing-topic']);
});
