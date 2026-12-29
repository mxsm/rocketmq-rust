import { expect, test, type Page } from "@playwright/test";

import { demoCapabilities, demoClusters } from "../src/data/demo";
import { demoFleetHealth, demoFleetHealthQuality } from "../src/data/phase2HealthDemo";
import { dutyPage, dutyPath, installWebMcpData, routeUrl } from "./fixtures/webmcpData";

interface ToolDocument extends Document {
  modelContext: {
    getTools(): Promise<{ name: string }[]>;
    executeTool(tool: { name: string }, input: object): Promise<string>;
  };
}

async function queue(page: Page, input: object) {
  return page.evaluate(async (args) => {
    const context = (document as ToolDocument).modelContext;
    const tool = (await context.getTools()).find(({ name }) => name === "list_incident_queue");
    if (!tool) throw new Error("Incident queue not registered");
    try {
      return JSON.parse(await context.executeTool(tool, args));
    } catch {
      return null;
    }
  }, input);
}

test("the browser keeps v1 booleans and requires explicit v2 for nullable incident quality", async ({ page, baseURL }, info) => {
  const http = await installWebMcpData(page, baseURL!);
  try {
    const snapshot = dutyPage();
    let missing = false;
    // Exercise the summary endpoint used by mixed-version control planes.
    await page.route(url => url.pathname === "/v1/operations/duty-queue", route =>
      route.fulfill({ status: 404, json: { code: "not_found" } }));
    await page.route(url => url.pathname === dutyPath, route => route.fulfill({
      json: missing ? {
        ...snapshot,
        items: [snapshot.items[0], { incident: snapshot.items[1].incident, diagnosis_summary: null }],
      } : snapshot,
    }));
    await page.goto(routeUrl("/incidents", true));
    await expect(page.getByText("Partial diagnosis", { exact: true })).toBeVisible();
    await expect.poll(() => page.evaluate(async () =>
      (await (document as ToolDocument).modelContext.getTools()).map(tool => tool.name),
    )).toContain("list_incident_queue");
    const v1 = await queue(page, {});
    expect(Object.keys(v1).sort()).toEqual(["has_more", "incidents", "observed_at", "partial"]);
    expect(v1.partial).toBe(false);
    expect(v1.incidents).toHaveLength(2);
    expect(v1.incidents).toEqual(expect.arrayContaining([
      expect.objectContaining({ partial: true, stale: false }),
      expect.objectContaining({ partial: false, stale: false }),
    ]));
    expect(await queue(page, { version: "v1" })).toEqual(v1);
    expect(await queue(page, { version: "v3" })).toBeNull();
    missing = true;
    await page.reload();
    await expect(page.getByText("Revision count unknown", { exact: true })).toBeVisible();
    await expect(page.getByText("Diagnosis summary unavailable", { exact: true })).toBeVisible();
    await expect.poll(() => page.evaluate(async () =>
      (await (document as ToolDocument).modelContext.getTools()).map(tool => tool.name),
    )).toContain("list_incident_queue");
    expect(await queue(page, {})).toBeNull();
    const v2 = await queue(page, { version: "v2" });
    expect(v2).toMatchObject({
      schema_version: "rocketmq-sre.incident-queue.v2",
      partial: false,
      incidents: expect.arrayContaining([expect.objectContaining({
        id: snapshot.items[1].incident.id, revision_count: null,
        partial: null, stale: null, coverage_partial: null, source_gaps: ["summary_missing"],
      })]),
    });
    expect(http.calls.some(call => call.url.pathname.startsWith("/v1/incidents/"))).toBe(false);
    await page.locator(".incident-inbox-timeline").screenshot({ path: info.outputPath("incident-quality.png") });
  } finally {
    await http.dispose();
  }
});

test.describe("manual pages without browser support", () => {
  for (const [locale, unknown, reason, age, gap, refresh, risk] of [
    ["zh-CN", "容量未知", "缺少健康报告", "10 分钟前 · 未知 1 项", "disk · 缺少埋点", "刷新证据", "存在容量风险 · 数据不全"],
    ["en-US", "Capacity unknown", "No health report", "10 min ago · 1 unknown", "disk · Missing instrumentation",
      "Refresh evidence", "Capacity risk detected · Incomplete data"],
  ] as const) {
    test(`fleet distinguishes missing capacity and the oldest available source in ${locale}`, async ({ page, baseURL }, info) => {
      const http = await installWebMcpData(page, baseURL!, locale);
      try {
        const [cluster] = demoClusters;
        const legacy = demoFleetHealth();
        const quality = demoFleetHealthQuality();
        const report = quality.clusters[0];
        const first = { ...report, report_present: false, report_observed_at: null, missing_reasons: ["report_missing"] };
        const next = {
          ...report, capacity_state: "risk", source_observed_at: quality.evaluated_at,
          partial: true, missing_reasons: ["window_missing"],
        };
        let refreshed = false;
        await page.route(url => url.pathname === "/v1/fleet/health", route => route.fulfill({ json: legacy }));
        await page.route(url => url.pathname === "/v1/fleet/health/quality", route => route.fulfill({
          json: { ...quality, clusters: [refreshed ? next : first, ...quality.clusters.slice(1)] },
        }));
        await page.route("**/v1/clusters/*/capabilities", route => {
          const id = new URL(route.request().url()).pathname.split("/")[3];
          return route.fulfill({ json: {
            ...demoCapabilities[id],
            data_sources: [
              { id: "newer", availability: "queryable", freshness_ms: 60_000 },
              { id: "older", availability: "queryable", freshness_ms: 600_000 },
              { id: "disk", availability: "missing_instrumentation" },
            ],
          } });
        });
        await page.goto(routeUrl("/", true));
        const row = page.locator(".cluster-table tbody tr").filter({ hasText: cluster.external_cluster_key });
        await expect(row).toContainText(unknown);
        await expect(row).toContainText(reason);
        await expect(row).toContainText(age);
        await expect(row).toContainText(gap);
        await expect(row).not.toContainText(/未触发|healthy|No capacity trigger/);
        await page.locator(".cluster-table").screenshot({ path: info.outputPath(`fleet-quality-${locale}.png`) });
        refreshed = true;
        await page.getByRole("button", { name: refresh, exact: true }).click();
        await expect(row).toContainText(risk);
        await expect(row).not.toContainText(reason);
      } finally {
        await http.dispose();
      }
    });
  }
});
