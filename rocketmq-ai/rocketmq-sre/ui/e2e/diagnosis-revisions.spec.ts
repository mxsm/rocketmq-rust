import { expect, test } from "@playwright/test";
import receipts from "../../tests/fixtures/diagnosis/receipts.v1.json" with { type: "json" };
import { actionReadinessFixture } from "../src/features/incidents/test-fixtures/actionReadiness";
import { installWebMcpData, routeUrl } from "./fixtures/webmcpData";

for (const [locale, width, read, confirmed] of [
  ["zh-CN", 1440, "读取准备状态", "当前诊断已人工确认"],
  ["en-US", 390, "Read readiness", "Current diagnosis confirmed by an operator"],
] as const) {
  test(`diagnosis facts on manual pages without browser support in ${locale}`, async ({ page, baseURL }) => {
    await page.setViewportSize({ width, height: 940 });
    await installWebMcpData(page, baseURL!, locale);
    const { incident, revision, view } = actionReadinessFixture();
    const citation = { ...receipts.synchronous.revision.rule_result.findings[0].counter_evidence[0], evidence_id: revision.evidence_ids[0] };
    const item = { ...revision, status: "monitoring", hypotheses: receipts.synchronous.revision.hypotheses,
      rule_result: { ...revision.rule_result, pack_id: "consumer-lag.v2", pack_version: "2.0.0",
        findings: [{ counter_evidence: [citation, { ...citation, evidence_id: "not-visible" }] }] } };
    const path = "/v1/incidents/" + incident.id;
    await page.route(url => url.pathname === path, route => route.fulfill({
      json: { incident, timeline: [], diagnosis_revisions: [item] },
    }));
    await page.route(url => url.pathname === path + "/action-readiness", route => route.fulfill({
      json: { ...view, observed_at: new Date().toISOString(), valid_until: new Date(Date.now() + 60_000).toISOString(),
        binding: { ...view.binding, actor_subject: "synthetic-reader" } },
    }));
    await page.goto(routeUrl("/incidents/" + incident.id, true));
    const article = page.locator("#diagnosis-" + revision.id);
    await expect(article).toContainText("72%");
    await expect(article).not.toContainText("not-visible");
    const refresh = page.getByRole("button", { name: read, exact: true });
    await refresh.focus();
    await page.keyboard.press("Enter");
    if (width < 680) {
      const menu = page.getByRole("button", { name: /^Menu/ });
      await menu.focus();
      await page.keyboard.press("Enter");
      await expect(page.getByRole("navigation", { name: "Workspaces" })).toBeVisible();
      await page.keyboard.press("Enter");
      await expect(menu).toHaveAttribute("aria-expanded", "false");
      expect(await article.evaluate(el => el.clientWidth)).toBeGreaterThan(300);
    }
    const panel = page.locator(".supervised-diagnosis-steps article").first();
    const summary = page.locator(".incident-summary");
    await expect(panel).toContainText(confirmed);
    await expect(article).toContainText(confirmed);
    await expect(summary).toContainText(locale === "en-US" ? "Human confirmed" : "已人工确认");
    for (const [key, locator] of [["summary", summary], ["panel", panel], ["revision", article]] as const) {
      expect(await locator.evaluate(el => el.scrollWidth - el.clientWidth), key).toBeLessThanOrEqual(1);
      await test.info().attach(key, { body: await locator.screenshot({ path: test.info().outputPath(key + ".png") }), contentType: "image/png" });
    }
    const link = article.getByRole("link", { name: citation.evidence_id });
    await link.focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(/evidence\?.*evidence_id=/);
  });
}
