import { describe, expect, it } from "vitest";

import { demoCapabilities, demoClusters } from "@/data/demo";
import { demoFleetHealth, demoFleetHealthQuality } from "@/data/phase2HealthDemo";
import { healthQualityMessages } from "@/i18n/healthQualityMessages";

import { fleetQuality, summarizeCapability } from "./healthQuality";

const m = healthQualityMessages("en-US");
const cluster = demoClusters[0];

function complete() {
  const projection = demoFleetHealthQuality([cluster.id]);
  const row = projection.clusters[0];
  row.capacity_state = "clear";
  row.partial = false;
  row.missing_reasons = [];
  row.source_observed_at = projection.evaluated_at;
  projection.partial = false;
  return projection;
}

describe("fleet capacity projections", () => {
  it("keeps the quality read scoped and independent of a failed score read", () => {
    const quality = complete();
    expect(quality.clusters).toHaveLength(1);
    expect(fleetQuality(demoClusters, undefined, quality, m).capacities.get(cluster.id)?.label).toBe(m.clear);
    expect(fleetQuality(demoClusters, undefined, quality, m).capacities.get(demoClusters[1].id)?.label)
      .toBe(m.capacityUnknown);
  });

  it.each([
    { partial: true },
    { missing_reasons: ["window_stale"] },
    { missing_reasons: ["unknown-diagnostic"] },
    { report_present: false },
    { source_observed_at: null },
    { source_observed_at: "2099-01-01T00:00:00Z" },
    { region: "another" },
    { external_cluster_key: "another" },
  ])("does not infer clear from unverified quality %j", (patch) => {
    const quality = complete();
    Object.assign(quality.clusters[0], patch);
    expect(fleetQuality(demoClusters, demoFleetHealth(), quality, m).capacities.get(cluster.id)?.label)
      .toBe(m.capacityUnknown);
  });

  it("rejects duplicate rows and unsupported contracts without falling back to legacy trigger IDs", () => {
    const legacy = demoFleetHealth();
    legacy.clusters[0].triggered_sli_ids = ["disk_capacity"];
    const duplicate = complete();
    duplicate.clusters.push(duplicate.clusters[0]);
    const future = complete();
    Object.assign(future, { schema_version: "v99" });
    for (const invalid of [undefined, duplicate, future, { ...complete(), policy_version: "v99" }]) {
      expect(fleetQuality(demoClusters, legacy, invalid, m).capacities.get(cluster.id)?.label)
        .toBe(m.capacityUnknown);
    }
  });

  it("distinguishes queryable sources from missing observation ages", () => {
    const snapshot = demoCapabilities[cluster.id];
    expect(summarizeCapability({
      ...snapshot,
      data_sources: [
        { id: "disk", availability: "queryable", freshness_ms: 600_000 },
        { id: "cpu", availability: "queryable", freshness_ms: -1 },
        { id: "store", availability: "queryable", freshness_ms: NaN },
      ],
    }, m)).toEqual({ freshness: "10 min ago · 2 unknown", coverage: "100%", gap: "cpu · No observation age" });
  });
});
