import { defineConfig } from "@playwright/test";
import os from "node:os";
import path from "node:path";

const port = Number(process.env.SRE_WEBMCP_TEST_PORT ?? 32114);
const baseURL = `http://127.0.0.1:${port}`;

export default defineConfig({
  testDir: "./e2e",
  testMatch: ["diagnosis-revisions.spec.ts", "webmcp.spec.ts", "webmcp-rollout.spec.ts", "nameserver-history.webmcp.spec.ts", "health-quality.webmcp.spec.ts"],
  outputDir: path.join(os.tmpdir(), "rocketmq-sre-webmcp-e2e"),
  reporter: "line",
  fullyParallel: true,
  workers: 2,
  use: {
    baseURL, channel: "chrome", headless: true, viewport: { width: 1440, height: 900 },
  },
  projects: [
    { name: "native", grepInvert: /manual pages without browser support/,
      use: { launchOptions: { args: ["--enable-blink-features=WebMCP,WebMCPTesting"] } } },
    { name: "manual", grep: /manual pages without browser support/,
      use: { launchOptions: { args: ["--disable-blink-features=WebMCP,WebMCPTesting"] } } },
  ],
  webServer: {
    command: `npm run dev -- --host 127.0.0.1 --port ${port} --strictPort`,
    env: {
      VITE_SRE_API_MODE: "http", VITE_SRE_DEMO_MODE: "false", VITE_SRE_AUTH_MODE: "oidc",
      VITE_SRE_OIDC_AUTHORITY: baseURL + "/oidc", VITE_SRE_OIDC_CLIENT_ID: "sre-http-regression",
    },
    url: baseURL,
    reuseExistingServer: false,
  },
});
