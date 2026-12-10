import { createMemoryRouter } from 'react-router-dom';
import { expect, it } from 'vitest';
import { getActivity } from '../activity/activity-store';
import { canonicalRoutePatterns } from '../../router';
import { readTools } from '.';
import { navigationTools } from './navigation';
import { toolHarness } from './tool-test-support';

it('registers all eighteen tools with their expected read and content annotations', async () => {
  const { context } = await toolHarness(readTools);
  expect(Object.fromEntries((await context.getTools()).map(({ name, annotations }) => [name, annotations]))).toEqual({
    get_dashboard_context: { readOnlyHint: true }, get_cluster_overview: { readOnlyHint: true },
    get_topology: { readOnlyHint: true }, get_metric_history: { readOnlyHint: true },
    list_brokers: { readOnlyHint: true }, get_broker: { readOnlyHint: true }, list_topics: { readOnlyHint: true },
    get_topic: { readOnlyHint: true }, list_producers: { readOnlyHint: true }, open_page: {},
    list_consumer_groups: { readOnlyHint: true }, get_consumer_group: { readOnlyHint: true },
    get_consumer_client: { readOnlyHint: true }, query_messages: { readOnlyHint: true },
    get_message: { readOnlyHint: true, untrustedContentHint: true }, get_message_trace: { readOnlyHint: true },
    query_dlq_messages: { readOnlyHint: true, untrustedContentHint: true }, list_audit_events: { readOnlyHint: true }
  });
});

it('encodes a resource and navigates with the actual consumer detail query key', async () => {
  const router = createMemoryRouter(canonicalRoutePatterns.map((path) => ({ path })), { initialEntries: ['/dashboard'] });
  try {
    const harness = await toolHarness(navigationTools, {}, (path: `/${string}`) => { void router.navigate(path); });
    const opened = '/consumers/%25RETRY%25orders%2Fgroup?tab=progress';
    const result = await harness.invoke('open_page', {
      page: 'consumer_detail', target: '%RETRY%orders/group', filters: { tab: 'progress', cluster: 'east' }
    });
    expect(result).toMatchObject({ ok: true });
    expect(result.data).toEqual({ opened, ignoredFilters: ['cluster'] });
    expect(router.state.location).toMatchObject({ pathname: opened.split('?')[0], search: '?tab=progress' });
    expect(router.state.matches.slice(-1)[0]?.params).toEqual({ group: '%RETRY%orders/group' });
    expect(harness.fetch).not.toHaveBeenCalled();
    expect(getActivity().slice(-1)[0]?.argsSummary).toEqual({ page: 'consumer_detail' });
  } finally {
    router.dispose();
  }
});

it.each([
  ['dashboard', '/dashboard'], ['topology', '/topology'], ['topics', '/topics'],
  ['topic_detail', '/topics/resource'], ['consumers', '/consumers'], ['consumer_detail', '/consumers/resource'],
  ['producers', '/producers'], ['brokers', '/brokers'], ['broker_detail', '/brokers/resource'],
  ['messages', '/messages'], ['dlq', '/messages/dlq'], ['message_trace', '/message-trace'],
  ['audit', '/audit'], ['monitors', '/monitors'], ['config', '/config']
])('routes %s to %s and reports unsupported filter values', async (page, path) => {
  const harness = await toolHarness(navigationTools);
  expect((await harness.invoke('open_page', { page, target: 'resource', filters: { tab: 'unsupported' } })).data).toEqual({
    opened: path, ignoredFilters: ['tab']
  });
  expect(harness.navigate).toHaveBeenCalledExactlyOnceWith(path);
});

it.each([
  { page: 'topic_detail' }, { page: 'topic_detail', target: '..' },
  { page: 'topic_detail', target: 'https://example.invalid/' }, { page: 'broker_detail', target: '/absolute' },
  { page: 'sessions' }, { page: '/login' }, { page: 'dashboard', filters: { extra: 2 } },
  { page: 'dashboard', filters: { a: '', b: '', c: '', d: '', e: '', f: '' } },
  { page: 'consumer_detail', target: 'group', filters: { tab: 'https://example.invalid' } }
])('rejects invalid navigation input %j without navigating', async (input) => {
  const harness = await toolHarness(navigationTools);
  expect(await harness.invoke('open_page', input)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  expect(harness.navigate).not.toHaveBeenCalled();
});
