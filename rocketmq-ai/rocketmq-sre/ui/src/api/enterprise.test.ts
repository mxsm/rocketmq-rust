import { describe, expect, it, vi } from "vitest";

import {
  enterpriseDemoSnapshot,
  loadEnterpriseSnapshot,
  loadGovernanceVersions,
} from "./enterprise";

describe("enterprise operation read model", () => {
  const auth = { tenantId: "visible-tenant", clusterIds: ["east", "west"], subject: "reader", roles: ["diagnose"], token: "fixture" };

  it("loads just the selected HTTP section when other enterprise endpoints deny access", async () => {
    const fixture = enterpriseDemoSnapshot(auth);
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async (path) => {
      if (String(path).startsWith("/v1/fleet/overview")) return Response.json(fixture.fleet);
      return Response.json({ code: "unauthorized_scope" }, { status: 403 });
    });
    try {
      const signal = new AbortController().signal;
      const section = await loadEnterpriseSnapshot(auth, {}, false, signal, ["fleet"]);
      expect(Object.keys(section)).toEqual(["fleet"]);
      expect(section.fleet.tenant.id).toBe(auth.tenantId);
      expect(fetch).toHaveBeenCalledTimes(1);
      expect(fetch.mock.calls[0][1]).toMatchObject({ method: "GET", signal });
      await expect(loadEnterpriseSnapshot(auth, {}, false, signal, ["drPlans"])).rejects.toMatchObject({ status: 403 });
    } finally {
      fetch.mockRestore();
    }
  });

  it("binds demo registrations, artifacts and costs to the session including an empty fleet", async () => {
    const signal = new AbortController().signal;
    for (const clusters of [[], ["east"], ["west", "east"]]) {
      const owner = { ...auth, clusterIds: clusters };
      const page = await loadEnterpriseSnapshot(owner, {}, true, signal);
      expect(page.fleet.tenant.id).toBe(owner.tenantId);
      expect(page.fleet.registrations.map((r) => r.cluster_id)).toEqual(clusters);
      expect(page.finops.rows.every((r) => clusters.includes(r.dimensions.cluster_id))).toBe(true);
      expect(page.drPlans.items.every((r) => clusters.includes(r.cluster_id!))).toBe(true);
      const versions = await loadGovernanceVersions(page.governanceArtifacts.items[0].id, owner, true, signal);
      expect(versions.items.every((v) => v.tenant_id === owner.tenantId)).toBe(true);
    }
    const finance = { ...auth, roles: ["finops"] };
    await expect(loadEnterpriseSnapshot(finance, {}, true, signal, ["finops"])).resolves.toHaveProperty("finops");
    await expect(loadEnterpriseSnapshot(finance, {}, true, signal, ["fleet"])).rejects.toMatchObject({ status: 403 });
    await expect(loadEnterpriseSnapshot({ ...auth, roles: ["model-governance"] }, {}, true, signal, ["drPlans"])).rejects.toMatchObject({ status: 403 });
  });

  it("renders a bounded 100-cluster Fleet without issuing network requests", async () => {
    const fetch = vi.spyOn(globalThis, "fetch");
    const snapshot = await loadEnterpriseSnapshot(
      undefined,
      {},
      true,
    );

    expect(snapshot.fleet.registrations).toHaveLength(100);
    expect(snapshot.assets.items).toHaveLength(400);
    expect(snapshot.inspections.items[0]?.max_concurrency).toBe(8);
    expect(snapshot.inspections.items[0]?.cluster_ids).toHaveLength(100);
    expect(fetch).not.toHaveBeenCalled();
    fetch.mockRestore();
  });

  it("keeps DR exercises outside production cutover", () => {
    const snapshot = enterpriseDemoSnapshot();
    const modes = snapshot.drPlans.items.flatMap(
      (plan) => plan.allowed_modes,
    );

    expect(modes).toEqual(
      expect.arrayContaining([
        "readiness",
        "tabletop",
        "supervised_test",
      ]),
    );
    expect(modes).not.toContain("production_cutover");
    expect(
      snapshot.drExercises.items.every(
        (exercise) => exercise.boundary === "test_resources_only",
      ),
    ).toBe(true);
  });

  it("exposes governed versions with explicit signature state", async () => {
    const snapshot = enterpriseDemoSnapshot();
    const artifact = snapshot.governanceArtifacts.items[0];
    expect(artifact).toBeDefined();

    const versions = await loadGovernanceVersions(
      artifact!.id,
      undefined,
      true,
    );

    expect(versions.items).toHaveLength(1);
    expect(versions.items[0]?.artifact_id).toBe(artifact!.id);
    expect(versions.items[0]?.signature?.algorithm).toBe("ed25519");
  });

  it("reports missing cost coverage instead of fabricating zero", () => {
    const report = enterpriseDemoSnapshot().finops;

    expect(report.entries_missing_cost).toBeGreaterThan(0);
    expect(report.cost_coverage_basis_points).toBeLessThan(10_000);
    expect(report.warnings).toContain(
      "SLO outcome attribution is unavailable for 31 ledger entries.",
    );
    expect(report.chargeback_enabled).toBe(false);
  });
});
