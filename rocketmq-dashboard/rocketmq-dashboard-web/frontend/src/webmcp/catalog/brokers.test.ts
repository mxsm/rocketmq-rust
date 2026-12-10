import { expect, it } from 'vitest';
import { getActivity } from '../activity/activity-store';
import { brokerTools } from './brokers';
import { notFound, notFoundResult, toolHarness } from './tool-test-support';

const list = '/api/brokers';
const runtime = '/api/brokers/broker-a/runtime';
const config = '/api/brokers/broker-a/config';
const row = {
  clusterName: 'east', brokerName: 'broker-a', brokerId: 0, address: 'localhost:10911',
  role: 'MASTER', version: '5.5.0', produceTps: 3, consumeTps: 4
};

it('filters broker instances by the requested cluster and projects the matching count', async () => {
  const harness = await toolHarness(brokerTools, {
    [list]: { items: [{ ...row, extra: true }, { ...row, clusterName: 'west' }], total: 2 }
  });
  const result = await harness.invoke('list_brokers', { cluster: 'east' });
  expect(result.data).toEqual({ items: [row], total: 1 });
  harness.expectRequests('list_brokers', [list]);
});

it('bounds broker lists while keeping the count of matching instances', async () => {
  const items = Array.from({ length: 29 }, (_, brokerId) => ({ ...row, brokerId }));
  const harness = await toolHarness(brokerTools, { [list]: { items, total: items.length } });
  const result = await harness.invoke('list_brokers', {});
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result.data).toEqual({ items: items.slice(0, 25), total: 29 });
});

it('unions exact keys and prefixes for each requested broker section and always redacts sensitive entries', async () => {
  const harness = await toolHarness(brokerTools, {
    [runtime]: { brokerName: 'broker-a', address: 'localhost:10911', entries: { diskFree: '800', ignored: '9' } },
    [config]: { entries: {
      diskThreshold: '0.75', brokerRole: 'ASYNC_MASTER', accessKey: 'private', SECRET_KEY: 'private',
      databaseUrl: 'private', cookie: 'private', dashboardLink: 'https://private.invalid/', ignored: '9'
    } }
  });
  const result = await harness.invoke('get_broker', {
    brokerName: 'broker-a', sections: ['config', 'runtime'],
    keys: ['brokerRole', 'accessKey', 'SECRET_KEY', 'databaseUrl', 'cookie', 'dashboardLink'], keyPrefix: 'disk'
  });
  expect(result.data).toEqual({
    config: { entries: {
      diskThreshold: '0.75', brokerRole: 'ASYNC_MASTER', accessKey: '<redacted>', SECRET_KEY: '<redacted>',
      databaseUrl: '<redacted>', cookie: '<redacted>', dashboardLink: '<redacted>'
    } },
    runtime: { entries: { diskFree: '800' } }
  });
  expect(getActivity().slice(-1)[0]?.argsSummary).toEqual({ brokerName: 'broker-a' });
  harness.expectRequests('get_broker', [config, runtime]);
});

it.each([
  ['username/password pair', 'initAuthenticationUser', 'synthetic-user:synthetic-bootstrap-proof'],
  ['serialized user', 'initAuthenticationUser', '{"username":"synthetic-user","password":"synthetic-bootstrap-proof"}'],
  ['normalized alias', 'INIT_AUTHENTICATION_USER', 'synthetic-user:synthetic-bootstrap-proof']
])('redacts broker bootstrap data supplied as a %s', async (_format, bootstrapKey, bootstrapValue) => {
  const innerKey = 'innerClientAuthenticationCredentials';
  const harness = await toolHarness(brokerTools, {
    [config]: { entries: {
      [bootstrapKey]: bootstrapValue,
      [innerKey]: '{"accessKey":"synthetic-inner-user","secretKey":"synthetic-inner-proof"}',
      authenticationEnabled: 'true'
    } }
  });
  const result = await harness.invoke('get_broker', {
    brokerName: 'broker-a', sections: ['config'], keys: [bootstrapKey, innerKey, 'authenticationEnabled']
  });
  expect(result).toMatchObject({ ok: true });
  expect(result.data).toEqual({
    config: { entries: { [bootstrapKey]: '<redacted>', [innerKey]: '<redacted>', authenticationEnabled: 'true' } }
  });
  expect(JSON.stringify(result)).not.toMatch(/synthetic-/);
  harness.expectRequests('get_broker', [config]);
});

it('defaults to runtime and returns its first 25 sorted entries when no key filter is supplied', async () => {
  const entries = Array.from({ length: 30 }, (_, index) => ['entry' + String(index).padStart(2, '0'), String(index)]);
  const harness = await toolHarness(brokerTools, { [runtime]: { entries: Object.fromEntries([...entries].reverse()) } });
  const result = await harness.invoke('get_broker', { brokerName: 'broker-a' });
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result.data).toEqual({ runtime: { entries: Object.fromEntries(entries.slice(0, 25)) } });
  harness.expectRequests('get_broker', [runtime]);
});

it('preserves a partial section and stays within the 16 KiB UTF-8 budget for large values', async () => {
  const harness = await toolHarness(brokerTools, { [runtime]: { entries: { first: 'visible', second: 'あ'.repeat(9_000) } } });
  const result = await harness.invoke('get_broker', { brokerName: 'broker-a' });
  expect(result).toMatchObject({ ok: true, hasMore: true, data: { runtime: { entries: { first: 'visible' } } } });
  expect(Object.keys(result.data.runtime.entries)).toEqual(['first']);
  expect(new TextEncoder().encode(JSON.stringify(result)).length).toBeLessThanOrEqual(16 * 1024);
});

it.each([
  {}, { brokerName: '..' }, { brokerName: 'https://example.invalid/' },
  { brokerName: 'broker-a', keys: Array(21).fill('name') },
  { brokerName: 'broker-a', sections: ['status'] }
])('rejects invalid broker detail input %j', async (input) => {
  const harness = await toolHarness(brokerTools);
  expect(await harness.invoke('get_broker', input)).toMatchObject({ ok: false, error: { code: 'INVALID_ARGUMENT' } });
  expect(harness.fetch).not.toHaveBeenCalled();
});

it.each([
  ['list_brokers', {}, list], ['get_broker', { brokerName: 'broker-a' }, runtime]
] as const)('%s maps NOT_FOUND to the public hint', async (tool, input, path) => {
  const harness = await toolHarness(brokerTools, { [path]: notFound() });
  expect(await harness.invoke(tool, input)).toMatchObject(notFoundResult);
  harness.expectRequests(tool, [path]);
});
