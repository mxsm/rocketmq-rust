export const rolloutDomains = ["duty", "investigations", "changes", "reliability", "knowledge", "settings"] as const;
export type RolloutDomain = (typeof rolloutDomains)[number];

export interface RolloutPolicy {
  enabled: boolean;
  domains: readonly RolloutDomain[];
  tenants: readonly string[];
  tenantDomains?: readonly { tenant: string; domains: readonly RolloutDomain[] }[];
  legacyIncidentQueue?: boolean;
}

export interface RolloutSource {
  current(): RolloutPolicy | undefined;
  subscribe(listener: () => void): () => void;
}

const POLICY_PATH = "/webmcp-policy.json";
const POLL_MS = 10_000;
const REQUEST_TIMEOUT_MS = 4_000;
const MAX_AGE_MS = 15_000;
const uuid = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/i;

function validDomains(value: unknown): value is RolloutDomain[] {
  return Array.isArray(value) && value.length <= rolloutDomains.length &&
    value.every(domain => rolloutDomains.includes(domain)) && new Set(value).size === value.length;
}

export function parsePolicy(raw: unknown): RolloutPolicy | undefined {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const data = raw as Record<string, unknown>;
  if (Object.keys(data).some((key) => !["enabled", "domains", "tenants", "tenantDomains", "legacyIncidentQueue"].includes(key)) ||
      typeof data.enabled !== "boolean" ||
      (data.legacyIncidentQueue !== undefined && typeof data.legacyIncidentQueue !== "boolean") ||
      !validDomains(data.domains) ||
      !Array.isArray(data.tenants) || data.tenants.length > 512 ||
      !data.tenants.every((tenant) => typeof tenant === "string" && uuid.test(tenant))) return undefined;
  const tenants = data.tenants.map((id: string) => id.toLowerCase());
  const allowedTenants = new Set(tenants);
  if (allowedTenants.size !== tenants.length) return undefined;
  const tenantDomains: { tenant: string; domains: RolloutDomain[] }[] = [];
  if (data.tenantDomains !== undefined) {
    if (!Array.isArray(data.tenantDomains) || data.tenantDomains.length > tenants.length) return undefined;
    const seen = new Set<string>();
    for (const item of data.tenantDomains) {
      if (!item || typeof item !== "object" || Array.isArray(item) ||
          Object.keys(item).some(key => key !== "tenant" && key !== "domains") ||
          typeof item.tenant !== "string" || !validDomains(item.domains)) return undefined;
      const tenant = item.tenant.toLowerCase();
      if (!allowedTenants.has(tenant) || seen.has(tenant)) return undefined;
      tenantDomains.push({ tenant, domains: item.domains });
      seen.add(tenant);
    }
  }
  return { enabled: data.enabled, domains: data.domains, tenants, tenantDomains, legacyIncidentQueue: data.legacyIncidentQueue };
}

export function permitsTool(policy: RolloutPolicy | undefined, domain: RolloutDomain, tenant: string, name: string) {
  if (!policy?.enabled) return false;
  if (policy.legacyIncidentQueue && domain === "duty" && name === "list_incident_queue") return true;
  const id = tenant.toLowerCase();
  if (!policy.tenants.includes(id) || !policy.domains.includes(domain)) return false;
  const restriction = policy.tenantDomains?.find(entry => entry.tenant === id);
  return !restriction || restriction.domains.includes(domain);
}

/** Subscribe only while a scoped page has a tool and the browser provides the native API. */
export function createRolloutSource(): RolloutSource {
  const listeners = new Set<() => void>();
  let policy: RolloutPolicy | undefined;
  let validUntil = 0;
  let request: AbortController | undefined;
  let poll: number | undefined;
  let expiry: number | undefined;
  let timeout: number | undefined;

  function publish(next: RolloutPolicy | undefined) {
    window.clearTimeout(expiry);
    policy = next;
    validUntil = next ? Date.now() + MAX_AGE_MS : 0;
    if (next) expiry = window.setTimeout(() => publish(undefined), MAX_AGE_MS);
    for (const notify of listeners) notify();
  }

  async function refresh() {
    request?.abort();
    window.clearTimeout(timeout);
    const controller = new AbortController();
    request = controller;
    timeout = window.setTimeout(() => {
      controller.abort();
      if (request === controller) publish(undefined);
    }, REQUEST_TIMEOUT_MS);
    try {
      const response = await fetch(POLICY_PATH, {
        signal: controller.signal, cache: "no-store", credentials: "omit", mode: "same-origin", redirect: "error",
      });
      const body = response.ok ? await response.text() : "";
      const next = body.length > 0 && body.length <= 32_768 ? parsePolicy(JSON.parse(body)) : undefined;
      if (!controller.signal.aborted) publish(next);
    } catch {
      if (!controller.signal.aborted) publish(undefined);
    } finally {
      if (request === controller) window.clearTimeout(timeout);
    }
  }

  function onVisible() {
    if (document.visibilityState === "visible") void refresh();
  }
  return {
    // Background tabs may defer timers. Each execution also checks this deadline.
    current: () => Date.now() < validUntil ? policy : undefined,
    subscribe(listener) {
      listeners.add(listener);
      if (listeners.size === 1) {
        window.addEventListener("focus", refresh);
        document.addEventListener("visibilitychange", onVisible);
        poll = window.setInterval(refresh, POLL_MS);
        void refresh();
      }
      return () => {
        listeners.delete(listener);
        if (listeners.size) return;
        window.removeEventListener("focus", refresh);
        document.removeEventListener("visibilitychange", onVisible);
        window.clearInterval(poll);
        window.clearTimeout(timeout);
        request?.abort();
        request = undefined;
        publish(undefined);
      };
    },
  };
}

export const browserRollout = createRolloutSource();
