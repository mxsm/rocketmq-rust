import { expect, test } from '@playwright/test';
import { brokerName, group, interceptDashboardApi, producerGroup, topic } from './fixtures/dashboard-api';

test('renders the principal dashboard pages with native WebMCP disabled', async ({ page }) => {
  const api = await interceptDashboardApi(page);
  const errors: string[] = [];
  page.on('pageerror', (error) => errors.push(error.message));
  page.on('console', (message) => {
    if (message.type() === 'error') errors.push(message.text());
  });

  const pages = [
    { path: '/dashboard', heading: 'Operations overview', text: topic },
    { path: '/topology', heading: 'Live topology', text: brokerName },
    { path: '/topics', heading: 'Topics', row: topic },
    { path: '/consumers', heading: 'Consumer groups', row: group },
    { path: '/producers', heading: 'Producers', row: producerGroup },
    { path: '/brokers', heading: 'Cluster inventory', row: brokerName },
    { path: '/messages', heading: 'Message search' },
    { path: '/messages/dlq', heading: 'Dead-letter messages' },
    { path: '/message-trace', heading: 'Message trace' },
    { path: '/audit', heading: 'Audit', row: topic }
  ];

  for (const { path, heading, row, text } of pages) {
    await test.step(path, async () => {
      await page.goto(path);
      await expect(page.getByRole('heading', { name: heading, exact: true })).toBeVisible();
      if (row) await expect(page.getByRole('row', { name: new RegExp(row) }).first()).toBeVisible();
      if (text) await expect(page.getByText(text, { exact: true }).first()).toBeVisible();
      expect(await page.evaluate(() => typeof document.modelContext)).toBe('undefined');
      await expect(page.getByRole('region', { name: 'Agent activity' })).toHaveCount(0);
    });
  }
  expect(api.unexpected).toEqual([]);
  const requests = api.takeRequests();
  expect(requests.map(({ path }) => path)).toEqual(expect.arrayContaining([
    '/api/auth/session', '/api/config', '/api/topics', '/api/consumers', '/api/audit/events'
  ]));
  expect(requests.filter(({ agentTool }) => agentTool !== undefined)).toEqual([]);
  expect(errors).toEqual([]);
});

test('serves the dashboard favicon from a nested route', async ({ page }) => {
  await interceptDashboardApi(page);
  await page.goto('/messages/dlq');
  await expect(page.getByRole('heading', { name: 'Dead-letter messages' })).toBeVisible();

  const icon = page.locator('head link[rel="icon"]');
  await expect(icon).toHaveAttribute('href', '/favicon.ico');
  const response = await page.request.get(new URL('/favicon.ico', page.url()).href);
  expect(response.status()).toBe(200);
  expect(response.headers()['content-type']).toMatch(/^image\/(?:x-icon|vnd\.microsoft\.icon)(?:;|$)/i);
  const body = await response.body();
  expect(body.length).toBeGreaterThan(22);
  expect([...body.subarray(0, 4)]).toEqual([0, 0, 1, 0]);
  expect(body.readUInt16LE(4)).toBeGreaterThan(0);
});
