import { expect, it } from 'vitest';
import { getActivity } from '../activity/activity-store';
import { producerTools } from './producers';
import { notFound, notFoundResult, toolHarness } from './tool-test-support';

const list = '/api/producers';
const connectionPath = '/api/producers/connections?topic=%25RETRY%25orders&producerGroup=producer-a';
const row = { topic: '%RETRY%orders', producerGroup: 'producer-a', connectionCount: 3 };
const connection = { clientId: 'localhost@machine', clientAddr: 'localhost:11011', language: 'RUST', version: '5.5.0' };
const connectionArgs = { topic: row.topic, producerGroup: row.producerGroup };

it.each([
  [{}, [row, { ...row, topic: 'billing', producerGroup: 'producer-b' }]],
  [{ topic: row.topic }, [row]],
  [{ producerGroup: row.producerGroup }, [row]]
])('projects list results for producer filters %j', async (args, items) => {
  const harness = await toolHarness(producerTools, {
    [list]: [{ ...row, brokerNames: ['private'] }, { ...row, topic: 'billing', producerGroup: 'producer-b' }]
  });
  expect((await harness.invoke('list_producers', args)).data).toEqual({ items });
  harness.expectRequests('list_producers', [list]);
});

it('selects the connections endpoint when both exact names are supplied, caps the list and summarizes only names', async () => {
  const connections = Array.from({ length: 28 }, (_, i) => ({ ...connection, clientId: 'client' + i }));
  const harness = await toolHarness(producerTools, {
    [connectionPath]: { ...connectionArgs, connections: connections.map((client) => ({ ...client, hidden: 1 })) }
  });
  const result = await harness.invoke('list_producers', connectionArgs);
  expect(result).toMatchObject({ ok: true, hasMore: true });
  expect(result.data).toEqual({ connections: connections.slice(0, 25) });
  expect(getActivity().slice(-1)[0]?.argsSummary).toEqual(connectionArgs);
  harness.expectRequests('list_producers', [connectionPath]);
});

it.each([[{}, list], [connectionArgs, connectionPath]])('preserves NOT_FOUND and the hint for %j', async (args, path) => {
  const harness = await toolHarness(producerTools, { [path]: notFound() });
  expect(await harness.invoke('list_producers', args)).toMatchObject(notFoundResult);
  harness.expectRequests('list_producers', [path]);
});

it('rejects URL-shaped producer arguments before making requests', async () => {
  const harness = await toolHarness(producerTools);
  expect(await harness.invoke('list_producers', { producerGroup: 'https://example.invalid/' })).toMatchObject({
    ok: false, error: { code: 'INVALID_ARGUMENT' }
  });
  expect(harness.fetch).not.toHaveBeenCalled();
});
