import { afterEach, expect, it, vi } from 'vitest';
import { apiClient } from '../api/client';
import { brokerApi } from '../api/broker_api';
import { dashboardApi } from '../api/dashboard_api';
import { agentApis } from './agent-client';

afterEach(() => vi.unstubAllGlobals());

it('isolates attribution and cancellation from ordinary and concurrent agent calls', async () => {
  const fetch = vi.fn().mockImplementation(() => Promise.resolve(new Response(
    JSON.stringify({ success: true, code: 'OK', message: '', data: [] })
  )));
  vi.stubGlobal('fetch', fetch);
  const { signal } = new AbortController();
  await Promise.all([
    agentApis('list_brokers', signal).broker.list(),
    agentApis('other_tool').broker.list(),
    brokerApi.list(),
    apiClient.get('/manual')
  ]);
  const [first, second, normal, manual] = fetch.mock.calls;
  expect(first[0]).toBe(normal[0]);
  expect(first[1]).toMatchObject({ signal, credentials: 'include', headers: { 'X-Dashboard-Agent-Tool': 'list_brokers' } });
  expect(second[1].headers).toHaveProperty('X-Dashboard-Agent-Tool', 'other_tool');
  expect(normal[1].headers).not.toHaveProperty('X-Dashboard-Agent-Tool');
  expect(manual[1].headers).not.toHaveProperty('X-Dashboard-Agent-Tool');
});

it('attributes every request from the dashboard history pagination helpers', async () => {
  const response = (nextCursor: string | null) => new Response(JSON.stringify({
    success: true, code: 'OK', message: '', data: { points: [], nextCursor }
  }));
  const fetch = vi.fn()
    .mockResolvedValueOnce(response('next'))
    .mockResolvedValueOnce(response(null))
    .mockResolvedValueOnce(response(null))
    .mockResolvedValueOnce(response(null));
  vi.stubGlobal('fetch', fetch);
  const query = { date: '2026-12-09' };
  const agent = agentApis('get_metric_history');
  await agent.dashboard.brokerHistory(query);
  await agent.dashboard.topicHistory(query);
  await dashboardApi.topicHistory(query);

  expect(fetch.mock.calls.map(([path]) => path)).toEqual([
    '/api/dashboard/brokers/history?date=2026-12-09',
    '/api/dashboard/brokers/history?date=2026-12-09&cursor=next',
    '/api/dashboard/topics/history?date=2026-12-09',
    '/api/dashboard/topics/history?date=2026-12-09'
  ]);
  expect(fetch.mock.calls.map(([, request]) => request.headers['X-Dashboard-Agent-Tool'])).toEqual([
    'get_metric_history', 'get_metric_history', 'get_metric_history', undefined
  ]);
});

it('does not expire a newer session when a cancelled transport returns a late 401', async () => {
  const controller = new AbortController();
  let finish!: (response: Response) => void;
  vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>((resolve) => { finish = resolve; })));
  const expired = vi.fn();
  window.addEventListener('rocketmq-auth-expired', expired);
  try {
    const call = agentApis('list_brokers', controller.signal).broker.list();
    controller.abort();
    finish(new Response(null, { status: 401 }));
    await expect(call).rejects.toHaveProperty('name', 'AbortError');
    expect(expired).not.toHaveBeenCalled();
  } finally {
    window.removeEventListener('rocketmq-auth-expired', expired);
  }
});
