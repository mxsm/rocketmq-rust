import { expect, test, type Page } from "@playwright/test";
import type { NameserverRouteHistory } from "../src/api/types";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Incidents } from "../src/data/phase1Demo";
import { incidentId, installWebMcpData, routeUrl } from "./fixtures/webmcpData";

const path = "/incidents/" + incidentId;
const topic = "orders.%_A";
const window = { start: "2026-07-27T00:00:00.000001Z", end: "2026-07-28T00:00:00.000001Z" };
const peer = { peer_id: "ns-private-east", generation: "18446744073709551610", state: "observed" as const,
  published_at: "2026-07-27T08:50:00Z", sampled_at: "2026-07-27T09:00:00Z",
  oldest_broker_refresh_at: "2026-07-27T08:59:01Z", newest_broker_refresh_at: "2026-07-27T08:59:58Z", broker_endpoints: 2 };
const point = { evidence_id: "75000000-0000-4000-8000-000000000001", observed_at: "2026-07-27T09:00:01Z",
  comparison: "stable_observed_difference" as const, peers: [peer, {...peer, peer_id: "ns-private-west", generation: "81", broker_endpoints: 1}] };
const history: NameserverRouteHistory = { tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID,
  incident_id: incidentId, topic, window, retained_from: "2026-07-01T00:00:00Z", retained_until: "2026-07-31T00:00:00Z",
  retention_days: 30, state: "stable_difference", truncated: false, points: [point], current: null };

async function open(page: Page, baseURL: string, resource: string) {
  const view = phase1Incidents.items[0];
  await page.route("**/v1" + path, route => route.fulfill({ json: { ...view, incident: { ...view.incident, resource } } }));
  const url = new URL(routeUrl(path, true), baseURL);
  url.searchParams.set("window_start", window.start);
  url.searchParams.set("window_end", window.end);
  await page.goto(url.href);
}

async function snapshot(page: Page) {
  return page.evaluate(async () => {
    const ctx = (document as Document & { modelContext: {
      getTools(): Promise<{ name: string }[]>;
      executeTool(tool: { name: string }, input: object): Promise<string>;
    } }).modelContext;
    const tool = (await ctx.getTools()).find(item => item.name === "get_incident_summary");
    if (!tool) return null;
    return JSON.parse(await ctx.executeTool(tool, {}));
  });
}

test("historical NameServer route table and native incident summary share the same exact topic and window", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const reads: URL[] = [];
  await page.route("**/nameserver-route-history?*", route => {
    reads.push(new URL(route.request().url()));
    return route.fulfill({ json: history });
  });
  try {
    await open(page, baseURL!, "topic/" + topic);
    const row = page.getByRole("row").filter({hasText: "ns-private-east"});
    await expect(row).toContainText(point.peers[0].generation);
    await expect(row).toContainText(point.peers[0].sampled_at);
    await expect(page.getByText(/Stable route difference|持续路由差异/)).toBeVisible();
    await expect.poll(async () => (await snapshot(page))?.nameserver_route_history).toEqual({
      state: history.state, sample_count: 1, peer_count: 2, current_peer_count: null, truncated: false,
      window, latest_historical: {...point, peer_count: 2, peers_truncated: false}, current: null,
      retained_from: history.retained_from, retained_until: history.retained_until,
    });
    expect(reads.length).toBeGreaterThan(0);
    expect(Object.fromEntries(reads.at(-1)!.searchParams)).toEqual({cluster_id: DEMO_CLUSTER_ID, topic, ...window});
    const before = reads.length;
    await snapshot(page);
    expect(reads).toHaveLength(before);
  } finally { await http.dispose(); }
});

test("historical NameServer projection bounds both source lists and isolates the independent recent point", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const rows = ["ns-a", "ns-b", "172.16.42.1:9876", "ns-d", "ns-e"].map((peer_id, index) => ({
    ...peer, peer_id, generation: String(index + 1), endpoint: "broker.internal.lan", instance: "sha256:private-attestation",
  }));
  const latest = { ...point, evidence_id: "75000000-0000-4000-8000-000000000002", observed_at: "2026-07-27T11:00:00Z", peers: rows };
  const recent = { ...latest, evidence_id: "75000000-0000-4000-8000-000000000003", observed_at: "2026-07-30T23:58:00Z",
    peers: rows.map((row, i) => ({ ...row, peer_id: "recent-" + i, generation: "16" })) };
  await page.route("**/nameserver-route-history?*", route => route.fulfill({json: {
    ...history, state: "incomplete", points: [point, latest], current: recent,
  }}));
  try {
    await open(page, baseURL!, "topic/" + topic);
    await expect.poll(async () => (await snapshot(page))?.nameserver_route_history?.state).toBe("incomplete");
    const result = (await snapshot(page)).nameserver_route_history;
    expect(result).toMatchObject({window, sample_count: 2, peer_count: 7, current_peer_count: 5,
      latest_historical: {evidence_id:latest.evidence_id, observed_at:latest.observed_at, peer_count:5, peers_truncated:true},
      current: {evidence_id:recent.evidence_id, observed_at:recent.observed_at, peer_count:5, peers_truncated:true}});
    expect(result.latest_historical.peers.map((row: {peer_id: string | null}) => row.peer_id)).toEqual(["ns-a","ns-b",null,"ns-d"]);
    expect(result.current.peers.map((row: {peer_id: string}) => row.peer_id)).toEqual(["recent-0","recent-1","recent-2","recent-3"]);
    expect(result.latest_historical.peers[0].generation).toBe("1");
    expect(result.current.peers[0].generation).toBe("16");
    expect(JSON.stringify(result)).not.toMatch(/172\.16|broker\.internal|private-attestation/);
  } finally { await http.dispose(); }
});

test("historical NameServer projection drops other scope data and denied reads", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const attempts = [{ ...history, cluster_id: "another-cluster" }, { ...history, tenant_id: "another-tenant" },
    { ...history, incident_id: "another-incident" }, { ...history, topic: topic + "-copy" },
    { ...history, window: { ...window, start: "2026-07-27T00:00:00.000002Z" } }, null];
  try {
    for (const response of attempts) {
      await page.route("**/nameserver-route-history?*", route => response ? route.fulfill({json:response}) : route.fulfill({status:403}));
      await open(page, baseURL!, "namesrv-route/" + topic);
      await expect(page.getByText(/Route history is unavailable|当前范围的路由历史不可用/)).toBeVisible();
      await expect(page.getByText(point.peers[0].peer_id)).toHaveCount(0);
      await expect.poll(async () => (await snapshot(page))?.id).toBe(incidentId);
      expect(await snapshot(page)).not.toHaveProperty("nameserver_route_history");
    }
  } finally { await http.dispose(); }
});

test("historical NameServer summaries revoke the previous window while the next read is pending", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const nextStart = "2026-07-27T10:00:00.000001Z";
  let release!: () => void;
  const barrier = new Promise<void>(resolve => { release = resolve; });
  await page.route("**/nameserver-route-history?*", async route => {
    if (new URL(route.request().url()).searchParams.get("start") !== nextStart) return route.fulfill({json: history});
    await barrier;
    return route.fulfill({json: {...history, window: {...window, start: nextStart}, state: "no_observations", points: []}});
  });
  try {
    await open(page, baseURL!, "topic/" + topic);
    await expect.poll(async () => (await snapshot(page))?.nameserver_route_history?.state).toBe("stable_difference");
    const old = await page.evaluateHandle(async () => {
      const ctx = (document as Document & { modelContext: { getTools(): Promise<{name:string}[]> }}).modelContext;
      return (await ctx.getTools()).find(item => item.name === "get_incident_summary")!;
    });
    const pending = page.waitForRequest(request => new URL(request.url()).searchParams.get("start") === nextStart);
    await page.evaluate(start => {
      const url = new URL(location.href);
      url.searchParams.set("window_start", start);
      globalThis.history.pushState(globalThis.history.state, "", url);
      dispatchEvent(new PopStateEvent("popstate", {state:globalThis.history.state}));
    }, nextStart);
    await pending;
    await expect(page.getByText(peer.peer_id)).toHaveCount(0);
    expect((await snapshot(page))?.nameserver_route_history).toBeUndefined();
    expect(await page.evaluate(async tool => {
      const ctx = (document as Document & {modelContext: {executeTool(tool: {name:string}, input: object): Promise<string>}}).modelContext;
      try { await ctx.executeTool(tool, {}); return false; } catch { return true; }
    }, old)).toBe(true);
    release();
    await expect.poll(async () => (await snapshot(page))?.nameserver_route_history?.state).toBe("no_observations");
  } finally { release(); await http.dispose(); }
});

test("manual pages without browser support distinguish expired NameServer history and unknown sources from the recent sample", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const current = { ...point, observed_at: "2026-08-31T23:58:00Z", comparison: "incomparable",
    peers: [{...point.peers[0], state: "unknown", generation: null, sampled_at: null,
    published_at: null, oldest_broker_refresh_at: null, newest_broker_refresh_at: null, broker_endpoints: null}]};
  await page.route("**/nameserver-route-history?*", route => route.fulfill({json: {
    ...history, state: "history_expired", retained_from: "2026-08-02T00:00:00Z", retained_until: "2026-09-01T00:00:00Z", points: [], current,
  }}));
  try {
    await open(page, baseURL!, "namesrv-route/" + topic);
    await expect(page.getByText(/Historical window has expired|历史窗口已过保留期/)).toBeVisible();
    await expect(page.getByRole("heading", {name: /Latest stored sample|最新已存样本/})).toBeVisible();
    const row = page.getByRole("row").filter({hasText: "ns-private-east"});
    await expect(row.getByRole("cell", { name: /^(Unknown|未知)$/ })).toHaveCount(6);
    expect(await page.evaluate(() => "modelContext" in document)).toBe(false);
  } finally { await http.dispose(); }
});
