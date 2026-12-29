import type { Page } from "@playwright/test";
import { demoClusters } from "../../src/data/demo";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Incidents } from "../../src/data/phase1Demo";
import type { AuditPage, PostmortemView } from "../../src/api/types";
import { actionPlanFixture, planReadinessFixture } from "../../src/features/incidents/test-fixtures/actionReadiness";
import { observationFixture } from "../../src/features/executions/test-fixtures/observation";
import { oidcUser } from "./evidenceData";
import { EvidenceHttpFixture } from "./evidenceHttp";

export const incidentId = phase1Incidents.items[0].incident.id;
export const postmortemId = "37000000-0000-4000-8000-000000000001";
const { planView } = actionPlanFixture();
planView.plan.status = "approved";
const execution = observationFixture();
export const planId = planView.plan.id;
export const executionId = execution.view.binding.execution_id;
export const correlationId = execution.view.binding.correlation_id;
const now = phase1Incidents.observed_at;
const postmortem: PostmortemView = {
  postmortem: { id: postmortemId, tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID, incident_id: incidentId,
    created_at: now, updated_at: now, current_revision: 1, status: "draft", created_by: "fixture" },
  revisions: [], action_items: [], recurrences: [], todos: [], execution_journal_empty: true,
};
const audit: AuditPage = {
  schema_version: "rocketmq-sre.audit-page.v1", correlation_id: correlationId, partial: false,
  items: [{ id: "60000000-0000-4000-8000-000000000001", tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID,
    correlation_id: correlationId, event_kind: "plan_created", occurred_at: now, actor_role: "operator",
    actor_subject: "synthetic-private-operator", resource_kind: "plan", resource_id: planId,
    reason_code: "created", details: { private_note: "synthetic-private-audit-details" } }],
};

export function routeUrl(route: string, http = false) {
  const params = new URLSearchParams({ cluster_id: DEMO_CLUSTER_ID,
    window_start: "2026-07-27T00:00:00Z", window_end: "2026-07-28T00:00:00Z" });
  if (!http) params.set("demo", "1");
  return route + "?" + params;
}

export const dutyPath = "/v1/operations/duty-queue/incidents";
export function dutyPage() {
  const timestamp = Date.now();
  return {
    schema_version: "rocketmq-sre.duty-incidents.v1",
    observed_at: new Date(timestamp).toISOString(),
    expires_at: new Date(timestamp + 120_000).toISOString(),
    partial: false, warnings: [], first_cursor: "duty.start", next_cursor: null,
    items: phase1Incidents.items.map(({ incident }, i) => ({
      incident,
      diagnosis_summary: {
        revision_count: i === 0 ? 2 : 1,
        latest_diagnosis_partial: i !== 0,
        observed_at: new Date(timestamp - 60_000).toISOString(),
        valid_until: new Date(timestamp + 240_000).toISOString(),
        source_gaps: [],
      },
    })),
  };
}

export async function installWebMcpData(page: Page, baseURL: string, locale = "en-US") {
  const user = oidcUser("synthetic-reader", demoClusters.map(cluster => cluster.id));
  user.profile.rocketmq_tenant = DEMO_TENANT_ID;
  user.profile.roles.push("operator", "approver", "model-governance", "rocketmq:onboard");
  const fixture = new EvidenceHttpFixture(page, baseURL, call => {
    const { pathname } = call.url;
    if (call.method === "GET") {
      if (pathname === "/v1/clusters") return { body: demoClusters };
      // The compatibility suite models a server with only the older duty list.
      if (pathname === "/v1/operations/duty-queue") return { status: 404, body: { code: "not_found" } };
      if (pathname === dutyPath && call.url.searchParams.get("cluster_id") === DEMO_CLUSTER_ID)
        return { body: dutyPage() };
      if (pathname === "/v1/incidents" && call.url.searchParams.get("cluster_id") === DEMO_CLUSTER_ID)
        return { body: phase1Incidents };
      if (pathname === "/v1/incidents/" + incidentId + "/shift-handoffs") {
        return { body: { tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID, incident_id: incidentId,
          current_basis: null, notification_targets: [], targets_truncated: false, next_before: null,
          versions: [{ handoff_id: incidentId, event_id: incidentId, version: 1, kind: "created", occurred_at: now,
            actor: "synthetic-private-handoff-author", notes: {owner: "next-shift", next_check_at: now,
              open_questions: "synthetic-private-handoff-question", ruled_out: ""}, basis: null, accepted_at: null, delivery_id: null }] } };
      }
      if (pathname === "/v1/incidents/" + incidentId) {
        const view = phase1Incidents.items[0];
        const base = { ...view.timeline[0], event_type: "notification_delivery",
          actor: { subject: "system:notification-outbox" }, summary: "synthetic-private-notification", incident_id: incidentId };
        return { body: { ...view, timeline: [...view.timeline,
          { ...base, id: "email", details: { status: "failed", error_code: "channel_transport_unavailable" } },
          { ...base, id: "webhook", details: { status: "delivered", channel: "signed_webhook", http_status: 204 } },
          { ...base, id: "legacy", details: { status: "delivered" } },
        ] } };
      }
      if (pathname === "/v1/postmortems/" + postmortemId) return { body: postmortem };
      if (pathname === "/v1/plans/" + planId) return { body: planView };
      if (pathname === "/v1/plans/" + planId + "/executions") return { body: execution.page };
      if (pathname === "/v1/executions/" + executionId + "/observation") return { body: {
        ...execution.view, observed_at: new Date(Date.now() - 60_000).toISOString(),
        valid_until: new Date(Date.now() - 30_000).toISOString(),
      } };
      if (pathname === "/v1/audit/" + correlationId) return { body: audit };
      if (pathname === "/v1/resource-quarantines") return { body: { schema_version: "rocketmq-sre.resource-quarantine-page.v1", partial: false, items: [] } };
    }
    // The plan page can read readiness during rendering. Tool calls themselves must issue zero requests.
    if (call.method === "POST" && pathname.endsWith("/action-readiness")) {
      const readiness = planReadinessFixture(planView, 0, user.profile.sub);
      const observed = new Date().toISOString();
      readiness.valid_until = new Date(Date.now() + 60_000).toISOString();
      for (const stage of [readiness.stages.qualification, readiness.stages.compensation]) {
        Object.assign(stage, { state: "satisfied", source: "independent_logger_drill", reason_codes: ["observation_available"],
          observed_at: observed, valid_until: readiness.valid_until });
      }
      readiness.execution_readiness = "satisfied";
      for (const stage of Object.values(readiness.stages)) stage.state = "satisfied";
      Object.assign(readiness.stages.approval, { source: "stored_approval", reason_codes: ["observation_available"],
        observed_at: observed, valid_until: readiness.valid_until });
      Object.assign(readiness.stages.target, { source: "stored_preparation", reason_codes: ["observation_available"] });
      return { body: readiness };
    }
  });
  await fixture.install(user, locale);
  await page.route("**/webmcp-policy.json", route => route.fulfill({ json: { enabled: true,
    domains: ["duty", "investigations", "changes", "reliability", "knowledge", "settings"], tenants: [DEMO_TENANT_ID] } }));
  return fixture;
}
