import { afterEach, describe, expect, it, vi } from "vitest";
import shippedPolicy from "../../public/webmcp-policy.json";
import { recordActivity } from "./activity";
import { createRolloutSource, parsePolicy, permitsTool } from "./rollout";

const tenant = "00000000-0000-4000-8000-000000000001";
const pilot = { enabled: true, domains: ["investigations"], tenants: [tenant] };
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("WebMCP rollout policy", () => {
  it("ships just the legacy queue and gives the global switch precedence", () => {
    const policy = parsePolicy(shippedPolicy);
    expect(permitsTool(policy, "duty", tenant, "list_incident_queue")).toBe(true);
    expect(permitsTool(policy, "duty", tenant, "get_duty_overview")).toBe(false);
    const disabled = parsePolicy({ ...shippedPolicy, enabled: false });
    expect(permitsTool(disabled, "duty", tenant, "list_incident_queue")).toBe(false);
  });

  it("requires an exact tenant and domain, and rejects invalid or unbounded configurations", () => {
    const policy = parsePolicy(pilot);
    expect(permitsTool(policy, "investigations", tenant, "list_evidence_metadata")).toBe(true);
    expect(permitsTool(policy, "investigations", "other", "list_evidence_metadata")).toBe(false);
    expect(permitsTool(policy, "settings", tenant, "get_system_status")).toBe(false);
    for (const value of [null, [], { ...pilot, enabled: "yes" }, { ...pilot, anyTenant: true },
      { ...pilot, domains: ["*"] }, { ...pilot, domains: ["duty", "duty"] },
      { ...pilot, tenants: ["*"] }, { ...pilot, tenants: [tenant, tenant] },
      { ...pilot, tenants: Array(513).fill(tenant) }, { ...pilot, legacyIncidentQueue: "false" }]) {
      expect(parsePolicy(value)).toBeUndefined();
    }
  });

  it("intersects tenant restrictions with site domains and preserves unlisted tenants' existing grants", () => {
    const other = "abcdef00-0000-4000-8000-000000000099";
    const third = "00000000-0000-4000-8000-000000000003";
    const raw = { enabled: true, tenants: [tenant, other.toUpperCase(), third], domains: ["duty", "knowledge"],
      tenantDomains: [{ tenant, domains: ["duty", "settings"] }, { tenant: other, domains: [] }] };
    const policy = parsePolicy(raw);
    expect(permitsTool(policy, "duty", tenant, "get_duty_overview")).toBe(true);
    expect(permitsTool(policy, "knowledge", tenant, "get_knowledge_matches")).toBe(false);
    expect(permitsTool(policy, "settings", tenant, "get_system_status")).toBe(false);
    expect(permitsTool(policy, "duty", other.toUpperCase(), "list_incident_queue")).toBe(false);
    expect(permitsTool(policy, "knowledge", third, "get_knowledge_matches")).toBe(true);
    expect(permitsTool(parsePolicy({ ...raw, legacyIncidentQueue: true }), "duty", other, "list_incident_queue")).toBe(true);
    expect(permitsTool(parsePolicy({ ...raw, enabled: false, legacyIncidentQueue: true }), "duty", other, "list_incident_queue")).toBe(false);
    for (const entries of [null, {}, [null], [{ tenant: "outside", domains: [] }],
      [{ tenant, domains: ["*"] }], [{ tenant, domains: ["duty", "duty"] }], [{ tenant, unexpected: true, domains: [] }],
      [{ tenant: other.toUpperCase(), domains: [] }, { tenant: other, domains: [] }], Array(4).fill({ tenant, domains: [] })]) {
      expect(parsePolicy({ ...raw, tenantDomains: entries })).toBeUndefined();
    }
  });

  it("refreshes on focus and poll, revokes on malformed responses and refuses a late superseded result", async () => {
    vi.useFakeTimers();
    let finish!: (response: Response) => void;
    const fetch = vi.fn<typeof globalThis.fetch>()
      .mockResolvedValueOnce(Response.json(pilot))
      .mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }))
      .mockResolvedValueOnce(new Response("<!doctype html>"))
      .mockResolvedValueOnce(Response.json(shippedPolicy));
    vi.stubGlobal("fetch", fetch);
    const source = createRolloutSource();
    const stop = source.subscribe(() => {});
    await vi.advanceTimersByTimeAsync(1);
    expect(source.current()?.domains).toEqual(["investigations"]);
    expect(fetch).toHaveBeenCalledWith("/webmcp-policy.json", expect.objectContaining({
      credentials: "omit", cache: "no-store", mode: "same-origin", redirect: "error",
    }));
    window.dispatchEvent(new Event("focus"));
    window.dispatchEvent(new Event("focus"));
    await vi.advanceTimersByTimeAsync(1);
    expect(source.current()).toBeUndefined();
    expect(fetch.mock.calls[1][1]?.signal?.aborted).toBe(true);
    finish(Response.json(pilot));
    await vi.advanceTimersByTimeAsync(1);
    expect(source.current()).toBeUndefined();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(source.current()?.legacyIncidentQueue).toBe(true);
    stop();
    expect(source.current()).toBeUndefined();
    const attempts = fetch.mock.calls.length;
    await vi.advanceTimersByTimeAsync(20_000);
    window.dispatchEvent(new Event("focus"));
    expect(fetch).toHaveBeenCalledTimes(attempts);
  });

  it("enforces the deadline even when a background tab suspends timers and the network ignores abort", async () => {
    vi.useFakeTimers();
    const fetch = vi.fn<typeof globalThis.fetch>().mockResolvedValueOnce(Response.json(pilot))
      .mockImplementation(() => new Promise(() => {}));
    vi.stubGlobal("fetch", fetch);
    const source = createRolloutSource();
    const stop = source.subscribe(() => {});
    await vi.advanceTimersByTimeAsync(1);
    expect(source.current()).toBeDefined();
    window.dispatchEvent(new Event("focus"));
    vi.setSystemTime(Date.now() + 15_001);
    expect(source.current()).toBeUndefined();
    await vi.advanceTimersByTimeAsync(4_001);
    expect(fetch.mock.calls[1][1]?.signal?.aborted).toBe(true);
    stop();
  });

  it("emits local counts keyed only by static tool, domain and result with bounded labels", () => {
    const receive = vi.fn();
    window.addEventListener("rocketmq-sre:webmcp-activity", receive);
    try {
      recordActivity("settings", "get_system_status", "registered");
      recordActivity("settings", "get_system_status", "succeeded", 12.6);
      recordActivity("settings", "get_system_status", "succeeded", 3.4);
      const details = receive.mock.calls.map(([event]) => event.detail);
      expect(Object.keys(details[0]).sort()).toEqual(["count", "domain", "outcome", "tool"]);
      expect(details[1]).toMatchObject({ domain: "settings", tool: "get_system_status", outcome: "succeeded", elapsedMs: 13 });
      expect(details[2].count).toBe(details[1].count + 1);
    } finally {
      window.removeEventListener("rocketmq-sre:webmcp-activity", receive);
    }
  });
});
