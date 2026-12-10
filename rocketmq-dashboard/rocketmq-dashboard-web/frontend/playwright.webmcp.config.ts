import { defineConfig } from '@playwright/test';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const port = Number(process.env.DASHBOARD_WEBMCP_TEST_PORT ?? 32124);
const baseURL = `http://127.0.0.1:${port}`;

const outputDir = process.env.DASHBOARD_WEBMCP_TEST_OUTPUT_DIR ??= mkdtempSync(join(tmpdir(), 'rocketmq-dashboard-webmcp-'));

export default defineConfig({
  testDir: './e2e',
  outputDir,
  reporter: 'line',
  use: {
    baseURL,
    channel: 'chrome',
    headless: true,
    viewport: { width: 1440, height: 900 },
    reducedMotion: 'reduce',
    trace: 'retain-on-failure'
  },
  projects: [
    {
      name: 'native',
      testMatch: 'webmcp.spec.ts',
      use: { launchOptions: { args: ['--enable-blink-features=WebMCP,WebMCPTesting'] } }
    },
    {
      name: 'manual',
      testMatch: 'webmcp-manual.spec.ts',
      use: { launchOptions: { args: ['--disable-blink-features=WebMCP,WebMCPTesting'] } }
    }
  ],
  webServer: {
    command: `npm run dev -- --host 127.0.0.1 --port ${port} --strictPort`,
    env: { VITE_WEBMCP: 'on', VITE_API_BASE_URL: '' },
    url: baseURL,
    reuseExistingServer: false
  }
});
