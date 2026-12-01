import { expect, test, type JSHandle, type Page } from "@playwright/test";

import { demoClusters } from "../src/data/demo";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Incidents } from "../src/data/phase1Demo";
import { oidcUser } from "./fixtures/evidenceData";
import { EvidenceHttpFixture } from "./fixtures/evidenceHttp";
import { incidentId, installWebMcpData, routeUrl } from "./fixtures/webmcpData";

type Policy = {
  enabled: boolean;
  domains: string[];
  tenants: string[];
  tenantDomains?: { tenant: string; domains: string[] }[];
  legacyIncidentQueue?: boolean;
};

interface Tool { name: string }
interface NativeDocument extends Document {
  modelContext: {
    getTools(): Promise<Tool[]>;
    executeTool(tool: Tool, input: object): Promise<string>;
  };
}
interface ActivityWindow extends Window { rolloutActivity: Record<string, unknown>[] }
const outsidePilotTenant = "00000000-0000-4000-8000-000000000099";

async function controlledPolicy(page: Page, baseURL: string, initial: Policy) {
  const url = new URL("/webmcp-policy.json", baseURL).href;
  let policy = initial;
  await page.route(url, route => route.fulfill({
    json: policy,
    headers: { "Cache-Control": "no-store" },
  }));
  return async (next: Policy) => {
    policy = next;
    // Focus is a documented policy refresh trigger. Observe the same-origin HTTP
    // transaction; the assertions below check the browser's actual registration.
    const response = page.waitForResponse(r => r.url() === url && r.status() === 200);
    await page.evaluate(() => window.dispatchEvent(new Event("focus")));
    await response;
  };
}

function names(page: Page) {
  return page.evaluate(async () => (await (document as NativeDocument).modelContext.getTools()).map(tool => tool.name));
}

function handle(page: Page, name: string) {
  return page.evaluateHandle(async expected => {
    const tool = (await (document as NativeDocument).modelContext.getTools()).find(value => value.name === expected);
    if (!tool) throw new Error("Tool is unavailable");
    return tool;
  }, name);
}

async function rejects(page: Page, tool: JSHandle<Tool>) {
  return page.evaluate(async retained => {
    try {
      await (document as NativeDocument).modelContext.executeTool(retained, {});
      return false;
    } catch {
      return true;
    }
  }, tool);
}

for (const [tenant, allowedRoute, allowedTool, deniedRoute] of [
  [DEMO_TENANT_ID, "/incidents", "list_incident_queue", "/assets"],
  [outsidePilotTenant, "/assets", "list_visible_assets", "/incidents"],
] as const) {
  test(`the same site grants only the selected domain to tenant ${tenant}`, async ({ page, baseURL }) => {
    const user = oidcUser("tenant-reader", [DEMO_CLUSTER_ID]);
    user.profile.rocketmq_tenant = tenant;
    const fixture = new EvidenceHttpFixture(page, baseURL!, call => {
      if (call.method === "GET" && call.url.pathname === "/v1/clusters")
        return { body: [{ ...demoClusters[0], id: DEMO_CLUSTER_ID, tenant_id: tenant }] };
      if (call.method === "GET" && call.url.pathname === "/v1/incidents")
        return { body: { ...phase1Incidents, items: [] } };
    });
    await fixture.install(user);
    const policy = {
      enabled: true, tenants: [DEMO_TENANT_ID, outsidePilotTenant], domains: ["duty", "investigations"],
      tenantDomains: [{ tenant: DEMO_TENANT_ID, domains: ["duty"] }, { tenant: outsidePilotTenant, domains: ["investigations"] }],
      legacyIncidentQueue: false,
    };
    const update = await controlledPolicy(page, baseURL!, policy);
    try {
      await page.goto(routeUrl(allowedRoute, true));
      await expect.poll(() => names(page)).toEqual([allowedTool]);
      const tool = await handle(page, allowedTool);
      const payload = await page.evaluate(retained => (document as NativeDocument).modelContext.executeTool(retained, {}), tool);
      expect(JSON.parse(payload)).toMatchObject(allowedRoute === "/assets" ? { items: [] } : { incidents: [] });
      await update({ ...policy, tenantDomains: policy.tenantDomains.map(entry => entry.tenant === tenant ? { tenant, domains: [] } : entry) });
      await expect.poll(() => names(page)).toEqual([]);
      expect(await rejects(page, tool)).toBe(true);
      await update(policy);
      await expect.poll(() => names(page)).toEqual([allowedTool]);
      await page.goto(routeUrl(deniedRoute, true));
      // Prove the denied page can register its tool with the same data and session.
      await update({ ...policy, tenantDomains: [] });
      await expect.poll(() => names(page)).toEqual([deniedRoute === "/assets" ? "list_visible_assets" : "list_incident_queue"]);
      await update(policy);
      await expect.poll(() => names(page)).toEqual([]);
    } finally {
      await fixture.dispose();
    }
  });
}

test("a tenant pilot enables one domain at a time and revokes retained native tool objects on policy refresh", async ({ page, baseURL }) => {
  const fixture = await installWebMcpData(page, baseURL!);
  const initial: Policy = { enabled: true, domains: ["investigations"], tenants: [outsidePilotTenant], legacyIncidentQueue: false };
  const update = await controlledPolicy(page, baseURL!, initial);
  try {
    await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === "/webmcp-policy.json" && response.ok()),
      page.goto(routeUrl("/assets")),
    ]);
    await expect(page.locator("main tbody tr").first()).toBeVisible();
    expect(await names(page)).toEqual([]);
    await update({ ...initial, tenants: [DEMO_TENANT_ID] });
    await expect.poll(() => names(page)).toEqual(["list_visible_assets"]);
    let retained = await handle(page, "list_visible_assets");
    const encoded = await page.evaluate(tool => (document as NativeDocument).modelContext.executeTool(tool, {}), retained);
    expect(JSON.parse(encoded)).toMatchObject({ items: expect.any(Array) });

    for (const [domain, route, name] of [
      ["duty", "/", "get_duty_overview"],
      ["changes", "/changes/runbooks", "list_visible_runbooks"],
      ["reliability", "/fleet", "get_fleet_summary"],
      ["settings", "/system", "get_system_status"],
      ["knowledge", "/knowledge", "get_knowledge_matches"],
    ]) {
      await update({ enabled: true, domains: [domain], tenants: [DEMO_TENANT_ID] });
      await expect.poll(() => names(page)).toEqual([]);
      expect(await rejects(page, retained)).toBe(true);
      await page.goto(routeUrl(route));
      await expect.poll(() => names(page)).toEqual([name]);
      retained = await handle(page, name);
    }

    await update({ enabled: true, domains: ["knowledge"], tenants: [outsidePilotTenant] });
    await expect.poll(() => names(page)).toEqual([]);
    expect(await rejects(page, retained)).toBe(true);
    await expect(page.getByRole("searchbox").first()).toBeVisible();
  } finally {
    await fixture.dispose();
  }
});

test("global rollback cancels an in-flight legacy incident read and preserves the manual queue after reload", async ({ page, baseURL }) => {
  const fixture = await installWebMcpData(page, baseURL!);
  const initial: Policy = { enabled: true, domains: [], tenants: [], legacyIncidentQueue: true };
  const update = await controlledPolicy(page, baseURL!, initial);
  await page.addInitScript(() => {
    const target = window as unknown as ActivityWindow;
    target.rolloutActivity = [];
    window.addEventListener("rocketmq-sre:webmcp-activity", event => {
      target.rolloutActivity.push(structuredClone((event as CustomEvent).detail));
    });
  });
  try {
    await page.goto(routeUrl("/incidents", true));
    const rows = page.locator(".incident-inbox-detail");
    await expect(rows).toHaveCount(2);
    await expect.poll(() => names(page)).toEqual(["list_incident_queue"]);
    const old = await handle(page, "list_incident_queue");
    const encoded = await page.evaluate(tool => (document as NativeDocument).modelContext.executeTool(tool, {}), old);
    const queue = JSON.parse(encoded);
    expect(Object.keys(queue).sort()).toEqual(["has_more", "incidents", "observed_at", "partial"]);
    expect(queue.incidents.map((incident: { id: string }) => incident.id)).toContain(incidentId);

    const pending = fixture.holdNext(call => call.method === "GET" && call.url.pathname === "/v1/incidents");
    const inFlight = rejects(page, old);
    await pending.entered;
    await update({ ...initial, enabled: false });
    await expect.poll(() => names(page)).toEqual([]);
    await expect.poll(() => fixture.aborted("/v1/incidents?")).toBe(true);
    await pending.release();
    expect(await inFlight).toBe(true);
    expect(await rejects(page, old)).toBe(true);

    const activity = () => page.evaluate(() => (window as unknown as ActivityWindow).rolloutActivity);
    await expect.poll(async () => (await activity()).map(event => event.outcome)).toEqual(expect.arrayContaining(["registered", "succeeded", "cancelled"]));
    const counts = new Map<unknown, number>();
    for (const event of await activity()) {
      expect(Object.keys(event).every(key => ["domain", "tool", "outcome", "count", "elapsedMs"].includes(key))).toBe(true);
      expect(event).toMatchObject({ domain: "duty", tool: "list_incident_queue" });
      expect(["registered", "registration_failed", "succeeded", "cancelled", "invalid_input", "denied", "unavailable", "truncated"]).toContain(event.outcome);
      const count = (counts.get(event.outcome) ?? 0) + 1;
      expect(event.count).toBe(count);
      counts.set(event.outcome, count);
      if ("elapsedMs" in event) {
        expect(Number.isInteger(event.elapsedMs)).toBe(true);
        expect(event.elapsedMs).toBeGreaterThanOrEqual(0);
      }
    }

    await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === "/webmcp-policy.json" && response.ok()),
      page.reload(),
    ]);
    await expect(rows).toHaveCount(2);
    expect(await names(page)).toEqual([]);
    await page.getByRole("searchbox").fill("order-worker");
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("href", new RegExp(incidentId));
  } finally {
    await fixture.dispose();
  }
});
