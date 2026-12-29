import { expect, test, type JSHandle, type Page } from "@playwright/test";
import { DEMO_CLUSTER_ID, DEMO_TENANT_ID, phase1Assets, phase1Conversations, phase1Inspections, phase1Investigations, phase1Topology } from "../src/data/phase1Demo";
import { correlationId, dutyPage, dutyPath, executionId, incidentId, installWebMcpData, planId, postmortemId, routeUrl } from "./fixtures/webmcpData";
import { run as savedRun, runList, runControls, runEvents } from "./fixtures/investigationRunData";
import { investigation as savedInvestigation, oidcUser } from "./fixtures/evidenceData";
import { demoOperationsReport, demoShiftHandoff } from "../src/data/phase2OperationsDemo";
import { demoCapabilityQuality } from "../src/data/evidenceQualityDemo";

interface DiscoveredTool {
  name: string;
  annotations: { readOnlyHint?: boolean };
}
interface Consumer {
  registerTool?: unknown;
  getTools(): Promise<DiscoveredTool[]>;
  executeTool(tool: DiscoveredTool, input: object): Promise<string>;
}
interface ToolDocument extends Document { modelContext: Consumer }
const investigation = phase1Investigations.items[0].investigation;
const conversation = phase1Conversations.items[0].conversation;
const inspection = phase1Inspections.items[0].run;
const scheduleId = "33000000-0000-4000-8000-000000000001";
const releaseId = "45000000-0000-4000-8000-000000000001";
const list = expect.any(Array);
const count = expect.any(Number);
const partial = expect.any(Boolean);
type Scenario = [string, string, Record<string, unknown>, "http"?];
const cases: Scenario[] = [
  ["/", "get_duty_overview", { incident_count: 2, items: list }],
  ["/incidents", "list_incident_queue", { incidents: [expect.objectContaining({ id: incidentId }), expect.any(Object)] }, "http"],
  ["/incidents/" + incidentId, "get_incident_summary", { id: incidentId, revision_count: 1, evidence_count: 2,
    handoffs: [expect.objectContaining({ event_id: incidentId, version: 1, kind: "created", notification_queued: false })],
    notification_attempts: { receiver_accepted: 1, failed: 1, retry_scheduled: 0, unverified: 1 } }, "http"],
  ["/incidents/" + incidentId + "/postmortem", "get_postmortem_inputs", { id: incidentId, evidence_count: 2 }],
  ["/postmortems/" + postmortemId, "get_postmortem_status", { id: postmortemId, status: "draft" }, "http"],
  ["/operations", "get_shift_handoff_summary", { new_incident_count: 1, unresolved_incident_count: 2,
    ended_incident_count: 0, awaiting_acknowledgement_count: 1, assigned_transfer_ids: [], assigned_transfers_truncated: false, truncated_groups: [], report: expect.any(Object) }],
  ["/action-items", "list_visible_action_items", { items: list }],
  ["/investigations", "list_visible_investigations", { items: list, observed_at: expect.any(String) }],
  ["/investigations/" + investigation.id, "get_investigation_summary", { id: investigation.id, status: expect.any(String) }],
  ["/ask", "list_visible_conversations", { items: expect.arrayContaining([expect.objectContaining({ id: conversation.id })]) }],
  ["/conversations/" + conversation.id, "get_conversation_status", { id: conversation.id, turn_count: count }],
  ["/assets", "list_visible_assets", { items: expect.arrayContaining([expect.objectContaining({ id: phase1Assets.items[0].id })]) }],
  ["/topology", "get_topology_summary", { asset_count: phase1Topology.assets.length, edge_count: phase1Topology.edges.length }],
  ["/evidence", "list_evidence_metadata", { evidence: list, partial }],
  ["/journeys", "get_visible_message_journey", { hops: list }],
  ["/changes/runbooks", "list_visible_runbooks", { runbooks: list }],
  ["/changes/calendar", "list_visible_change_windows", { windows: list }],
  ["/changes/schedules", "list_visible_schedules", { schedules: list }],
  ["/changes/schedules/" + scheduleId, "get_schedule_summary", { id: scheduleId, waiting_for_manual_gate: true }],
  ["/changes/releases", "list_visible_releases", { releases: list }],
  ["/changes/releases/" + releaseId, "get_release_status", { id: releaseId, status: expect.any(String) }],
  ["/changes/integrations", "get_delivery_summary", { deliveries: expect.arrayContaining([expect.objectContaining({ recipient_acknowledged: null })]) }],
  ["/changes/plans/" + planId, "get_plan_status", { id: planId, risk: "r1" }, "http"],
  ["/changes/executions/" + executionId, "get_execution_observation", { steps: list, stale: true, history: null }, "http"],
  ["/changes/audit/" + correlationId, "get_scoped_audit_summary", { event_count: 1, events: [{ event_kind: "plan_created", occurred_at: expect.any(String) }] }, "http"],
  ["/changes/quarantines", "list_visible_quarantines", { quarantines: [] }, "http"],
  ["/fleet", "get_fleet_summary", { visible_count: count, states: list, partial }],
  ["/fleet/compliance", "get_compliance_summary", { assets_on_page: count, critical_count: count, findings: list, partial }],
  ["/fleet/dr", "get_dr_summary", { plans: list, exercises: list, partial }],
  ["/inspections", "list_visible_inspections", { inspections: expect.arrayContaining([expect.objectContaining({ id: inspection.id })]), partial }],
  ["/inspections/" + inspection.id, "get_inspection_summary", { id: inspection.id, status: inspection.status }],
  ["/forecasts", "get_forecast_summary", { cluster_id: DEMO_CLUSTER_ID, partial, backlogs: expect.arrayContaining([
    expect.objectContaining({backlog_kind:"consumer_lag",warning_gate:expect.objectContaining({warning:false,minimum_lead_seconds:7200,reasons:["unknown_workload"]}),inputs:expect.arrayContaining([
      expect.objectContaining({role:"net_drain",origin:"derived",unit:"messages_per_second"}),
      expect.objectContaining({role:"arrival",origin:"unknown",value:null})])})]) }],
  ["/coverage", "get_coverage_summary", { execution_eligible: false }],
  ["/knowledge", "get_knowledge_matches", { mode: "metadata", items: list }],
  ["/clusters", "list_authorized_clusters", { clusters: list }],
  ["/clusters/" + DEMO_CLUSTER_ID, "get_cluster_snapshot", { cluster_id: DEMO_CLUSTER_ID, read_only_confirmed: true }],
  ["/models", "get_model_health_summary", { profile_count: count }],
  ["/governance", "get_governance_summary", { artifacts: count, compliant: expect.any(Boolean), partial }],
  ["/finops", "get_finops_summary", { cost_unit: "USD micros", rows: list, partial }],
  ["/autonomy", "get_autonomy_summary", { visible_outcomes: count }],
  ["/system", "get_system_status", { read_only_catalog: true }],
];
const manual = ["/changes", "/clusters/onboard"];

async function discover(page: Page) {
  return page.evaluate(async () => (await (document as ToolDocument).modelContext.getTools()).map(t => t.name));
}

async function waitForTool(page: Page, name: string) {
  await expect.poll(() => discover(page), { message: "Only the current authorized page tool should be discoverable" }).toEqual([name]);
}

async function expectRevoked(page: Page, old: JSHandle<DiscoveredTool>) {
  await expect.poll(() => discover(page)).toEqual([]);
  expect(await page.evaluate(async tool => {
    try {
      await (document as ToolDocument).modelContext.executeTool(tool, {});
      return false;
    } catch {
      return true;
    }
  }, old)).toBe(true);
}

test("native coverage task matches the desktop and manual recheck is bounded", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  const window = { start: "2026-07-27T12:00:00Z", end: "2026-07-27T12:05:00Z" };
  const read = { source: "prometheus", resource: "send-latency/orders", window, limit: 5 };
  const task = { pack: "send-latency.v2", field: "send-latency.proxy_exact_topic_latency", owner: "Proxy",
    object: read.resource, source_generation: null, observation_window: window, status: "stale", next_read: read,
    known_incidents: 2, unlinked_investigations: 1 };
  const reads: URL[] = [];
  await page.route("**/v1/capabilities/coverage?*", route => route.fulfill({ json: { quality:
    demoCapabilityQuality(DEMO_CLUSTER_ID, DEMO_TENANT_ID, []) } }));
  await page.route("**/v1/capabilities/evidence-tasks?*", route => route.fulfill({ json: {
    tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID, investigation_id: null, revision_id: null,
    counting_window: { start: "2026-07-27T00:00:00Z", end: "2026-07-28T00:00:00Z" },
    partial: true, tasks: [task] } }));
  await page.route("**/v1/evidence?*", route => {
    reads.push(new URL(route.request().url()));
    return route.fulfill({ json: { items: [], partial: false } });
  });
  try {
    await page.goto(routeUrl("/coverage", true));
    const row = page.getByRole("row").filter({ hasText: task.field });
    await expect(row).toContainText("2 · 1 unlinked");
    await expect(row).toContainText("Proxy");
    await expect(row).toContainText("Unknown");
    await waitForTool(page, "get_coverage_summary");
    const snapshot = await page.evaluate(async () => {
      const context = (document as ToolDocument).modelContext;
      const tool = (await context.getTools()).find(t => t.name === "get_coverage_summary")!;
      const calls = (globalThis as unknown as { __sreHttpSignals: object[] }).__sreHttpSignals;
      const count = calls.length;
      return { result: JSON.parse(await context.executeTool(tool, {})), extraRequests: calls.length - count };
    });
    expect(snapshot.extraRequests).toBe(0);
    expect(snapshot.result).toMatchObject({ collection_tasks_partial: true, collection_tasks: [expect.objectContaining({
      field: task.field, owner: task.owner, known_incidents: 2, unlinked_investigations: 1, next_read: read })] });
    expect(reads).toHaveLength(0);
    await row.getByRole("button", { name: "Check stored samples" }).click();
    await expect(row).toContainText("Returned 0");
    expect(Object.fromEntries(reads[0].searchParams)).toEqual({ cluster_id: DEMO_CLUSTER_ID, source: read.source,
      resource: read.resource, observed_from: window.start, observed_to: window.end, limit: "5" });
  } finally { await http.dispose(); }
});

test("native send latency exposes sampled stages without deriving network duration", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  const base = savedInvestigation("synthetic-reader");
  const codes = ["BROKER_SEND_LATENCY_WINDOW_OBSERVED", "PRODUCER_SEND_SAMPLES_OBSERVED", "PRODUCER_SEND_TIMEOUT_OBSERVED"];
  const revision = { ...base.diagnosis_revisions[0], pack_id: "send-latency.v3", pack_version: "3.0.0", partial: true, created_at: "2026-07-27T12:05:00Z",
    rule_result: { findings: codes.map(reason_code => ({ reason_code })), missing_required_evidence: ["send-stages.direct_parent_correlation"] } };
  const view = { ...base, investigation: { ...base.investigation, tenant_id: DEMO_TENANT_ID, cluster_id: DEMO_CLUSTER_ID }, diagnosis_revisions: [revision] };
  await page.route("**/v1/investigations/" + view.investigation.id, route => route.fulfill({ json: view }));
  try {
    await page.goto(routeUrl("/investigations/" + view.investigation.id, true));
    await expect(page.getByText(/Network duration · unmeasured/)).toContainText("Proxy · unknown");
    await waitForTool(page, "get_investigation_summary");
    const result = await page.evaluate(async () => {
      const ctx = (document as ToolDocument).modelContext;
      const tool = (await ctx.getTools()).find(t => t.name === "get_investigation_summary")!;
      return JSON.parse(await ctx.executeTool(tool, {}));
    });
    expect(result).toMatchObject({ revision_id: revision.id, partial: true, finding_codes: codes,
      send_stages: { producer_sampled: true, proxy_sampled: false, direct_parent_observed: false, network_duration_ms: null } });
  } finally { await http.dispose(); }
});

test("native Store diagnosis exposes the same replica generation, findings and gap as the desktop", async ({page,baseURL}) => {
  const http=await installWebMcpData(page,baseURL!);
  const generation="4c457f1d-8195-44cd-a8c5-dfd627975e01";
  const field="store-pressure.replica_coverage";
  const code="STORE_FLUSH_FRONTIER_STALLED";
  const base=savedInvestigation("synthetic-reader");
  const revision={...base.diagnosis_revisions[0],pack_id:"store-pressure.v3",pack_version:"3.0.0",
    created_at:"2026-07-27T12:05:00Z",rule_result:{missing_required_evidence:[field],findings:[{reason_code:code}]}};
  const view={...base,investigation:{...base.investigation,tenant_id:DEMO_TENANT_ID,cluster_id:DEMO_CLUSTER_ID},
    diagnosis_revisions:[revision]};
  const observation_window={start:"2026-07-27T12:04:30Z",end:revision.created_at};
  const task={pack:revision.pack_id,field,owner:"Store",object:"store-pressure/broker-a",source_generation:generation,
    observation_window,status:"partial",next_read:null,known_incidents:1,unlinked_investigations:0};
  await page.route("**/v1/investigations/"+view.investigation.id,route=>route.fulfill({json:view}));
  await page.route("**/v1/capabilities/evidence-tasks?*",route=>route.fulfill({json:{tenant_id:DEMO_TENANT_ID,
    cluster_id:DEMO_CLUSTER_ID,investigation_id:view.investigation.id,revision_id:revision.id,counting_window:observation_window,
    partial:false,tasks:[task]}}));
  try {
    await page.goto(routeUrl("/investigations/"+view.investigation.id,true));
    await expect(page.getByText(code,{exact:true})).toBeVisible();
    await expect(page.getByRole("row").filter({hasText:field})).toContainText(generation);
    await waitForTool(page,"get_investigation_summary");
    const result=await page.evaluate(async()=>{
      const context=(document as ToolDocument).modelContext;
      const tool=(await context.getTools()).find(t=>t.name==="get_investigation_summary")!;
      return JSON.parse(await context.executeTool(tool,{}));
    });
    expect(result).toMatchObject({revision_id:revision.id,finding_codes:[code],collection_tasks:[expect.objectContaining({
      field,source_generation:generation, observation_window})]});
  } finally {await http.dispose();}
});

for (const [route, name, expected, mode] of cases) {
  test(name + " on " + route, async ({ page, baseURL }) => {
    const http = await installWebMcpData(page, baseURL!);
    try {
      await page.goto(routeUrl(route, mode === "http"));
      await waitForTool(page, name);
      if (name === "get_plan_status") {
        await expect.poll(() => page.evaluate(async () => {
          const context = (document as ToolDocument).modelContext;
          const tool = (await context.getTools()).find(t => t.name === "get_plan_status");
          return tool && JSON.parse(await context.executeTool(tool, {})).logger_qualifications?.[0]?.qualification_state;
        })).toBe("satisfied");
      }
      const result = await page.evaluate(async (name) => {
        const mc = (document as ToolDocument).modelContext;
        const tool = (await mc.getTools()).find(candidate => candidate.name === name)!;
        const signals = (window as unknown as { __sreHttpSignals: { url: string }[] }).__sreHttpSignals;
        const start = signals.length;
        const encoded = await mc.executeTool(tool, {});
        let invalidRejected = false;
        try { await mc.executeTool(tool, { cluster_id: "outside" }); }
        catch { invalidRejected = true; }
        return { encoded, readOnly: tool.annotations.readOnlyHint, invalidRejected, calls: signals.slice(start).map(call => call.url) };
      }, name);
      expect(result.readOnly).toBe(true);
      expect(result.invalidRejected).toBe(true);
      expect(Buffer.byteLength(result.encoded)).toBeLessThanOrEqual(16 * 1024);
      expect(result.encoded).not.toMatch(/synthetic-private|vault:\/\/|s3:\/\/|"(?:access_token|idempotency_key|precondition_hash|plan_hash|signature|endpoint|secret_reference|message_body|content_hash)"\s*:/i);
      const snapshot = JSON.parse(result.encoded);
      expect(snapshot).toMatchObject(expected);
      if (name === "get_plan_status") {
        expect(snapshot.first_dispatch_ready).toBe(true);
        expect(snapshot.logger_qualifications).toEqual([{
          step_id: expect.any(String), target_state: expect.any(String), qualification_state: "satisfied",
          compensation_state: "satisfied", source: "independent_logger_drill",
          observed_at: expect.any(String), valid_until: expect.any(String),
        }]);
      }
      if (name === "get_incident_summary") {
        await expect(page.getByText(/未决问题.*synthetic-private-handoff-question/)).toBeVisible();
        expect(result.encoded).not.toContain("synthetic-private-handoff");
        await expect(page.getByText("Webhook 接收端已受理（HTTP 204）")).toBeVisible();
        await expect(page.getByText("通知渠道未接通，未发送")).toBeVisible();
        await expect(page.getByText("通知送达未核实")).toBeVisible();
      }
      for (const value of Object.values(snapshot)) if (Array.isArray(value)) expect(value.length).toBeLessThanOrEqual(25);
      if (name === "list_incident_queue") {
        expect(result.calls).toEqual(["/v1/operations/duty-queue/incidents?cluster_id=" + DEMO_CLUSTER_ID + "&cursor=duty.start&limit=50"]);
        await expect(page.locator(".incident-inbox-counts span:last-child b").filter({ hasText: /^2$/ })).toBeVisible();
        expect(http.calls.filter(call => call.url.pathname.startsWith("/v1/incidents/"))).toHaveLength(0);
        const ids = await page.locator(".incident-inbox-detail").evaluateAll(links => links.map(el => new URL((el as HTMLAnchorElement).href).pathname.split("/").at(-1)));
        expect(snapshot.incidents.map((row: { id: string }) => row.id)).toEqual(ids);
      } else {
        expect(result.calls).toEqual([]);
      }
      if (name === "get_shift_handoff_summary") {
        const groups = [
          ["班内新增", "new_incident_ids"], ["班内结束", "ended_incident_ids"],
          ["未解决 Incident", "unresolved_incident_ids"], ["待接手", "awaiting_acknowledgement_ids"],
        ];
        for (const [heading, key] of groups) {
          const section = page.locator(".operations-finding-section").filter({ has: page.getByRole("heading", { name: heading, exact: true }) });
          await expect(section).toBeVisible();
          const ids = await section.getByRole("link").evaluateAll(links => links.map(link =>
            new URL((link as HTMLAnchorElement).href).pathname.split("/").at(-1)));
          expect(snapshot[key]).toEqual(ids);
        }
      }
      const old = await page.evaluateHandle(async () => (await (document as ToolDocument).modelContext.getTools())[0]);
      await http.unload();
      await expectRevoked(page, old);
    } finally { await http.dispose(); }
  });
}

test("a continued run reopens its saved answer and current assessment through native WebMCP", async ({page,baseURL}) => {
  const http = await installWebMcpData(page,baseURL!);
  const run = savedRun();
  const url = new URL(routeUrl("/investigations/"+investigation.id,true),baseURL);
  const scope = {...run.initial_scope, tenant_id:DEMO_TENANT_ID, cluster_id:DEMO_CLUSTER_ID, investigation_id:investigation.id,
    time_range:{start:url.searchParams.get("window_start")!, end:url.searchParams.get("window_end")!}};
  run.initial_scope = run.effective_scope = scope;
  const source = {conversation_id:conversation.id,turn_id:"81000000-0000-4000-8000-000000000002",
    answer_revision_id:"81000000-0000-4000-8000-000000000001",evidence_ids:[incidentId]};
  run.answer_source=source;
  run.evidence_ids=run.supplied_evidence_ids=[incidentId];
  run.assessments=[{schema_version:"rocketmq-sre.hypothesis-assessment.v1",id:"81000000-0000-4000-8000-000000000004",
    run_id:run.id,scope,control_epoch:run.control_epoch,created_at:run.updated_at,summary:"private assessment prose",
    conclusion:{kind:"root_cause",statement:"private finding",supporting_evidence_ids:[],counter_evidence_ids:[incidentId]}}];
  const ownership = {tenant_id:scope.tenant_id,cluster_id:scope.cluster_id,investigation_id:scope.investigation_id};
  try {
    await page.route("**/v1/investigations/"+investigation.id,r=>r.fulfill({json:phase1Investigations.items[0]}));
    await page.route("**/v1/investigations/"+investigation.id+"/runs?*",r=>r.fulfill({json:{...runList([run]),...ownership}}));
    await page.route("**/v1/investigation-runs/"+run.id,r=>r.fulfill({json:run}));
    await page.route("**/v1/investigation-runs/"+run.id+"/controls",r=>r.fulfill({json:runControls(run)}));
    await page.route("**/v1/investigation-runs/"+run.id+"/events?*",r=>r.fulfill({json:{...runEvents(run),...ownership}}));
    url.searchParams.set("run_id",run.id);
    await page.goto(url.href);
    await expect(page.getByRole("link",{name:"查看来源回答修订"})).toHaveAttribute("href",new RegExp(source.answer_revision_id));
    await page.reload();
    await expect(page.getByRole("link",{name:/原始证据/})).toBeVisible();
    await waitForTool(page,"get_investigation_summary");
    const encoded=await page.evaluate(async()=>{
      const mc=(document as ToolDocument).modelContext;
      const tool=(await mc.getTools())[0];
      return mc.executeTool(tool,{});
    });
    expect(JSON.parse(encoded)).toMatchObject({run_id:run.id, answer_source:source,assessment_id:run.assessments[0].id,
      conclusion:"root_cause",counter_evidence_count:1,missing_requirement_count:0});
    expect(encoded).not.toContain("private finding");
  } finally {await http.dispose();}
});

test("a saved rules-only answer previews scoped evidence without exposing provisional text", async ({page,baseURL}) => {
  const http = await installWebMcpData(page,baseURL!);
  const answerId = "81000000-0000-4000-8000-000000000001";
  const turnId = "81000000-0000-4000-8000-000000000002";
  const now = demoShiftHandoff.generated_at;
  const path = `/v1/conversations/${conversation.id}`;
  const body = { ...phase1Conversations.items[0], investigation: investigation, conversation: {...conversation, investigation_id: investigation.id} };
  const turn = {id:turnId, conversation_id:conversation.id, tenant_id:conversation.tenant_id, cluster_id:conversation.cluster_id,
    sequence:1, question:"Synthetic question",resource:null,status:"answered",query_intent:null,correlation_id:turnId,created_at:now,completed_at:now};
  const answer = {id:answerId,conversation_id:conversation.id,turn_id:turnId,revision:1,answer:"synthetic-private-answer",mode:"rules_only",
    citations:[],evidence_ids:[],model_invocation_id:null,partial:true,warnings:[],created_at:now};
  try {
    await page.route("**" + path, route=>route.fulfill({json:body}));
    await page.route("**" + path + "/turns",route=>route.fulfill({json:{items:[{turn,answer,diagnosis_revision:null},
      {turn:{...turn,id:crypto.randomUUID(),sequence:2,status:"collecting",completed_at:null},answer:null,diagnosis_revision:null}],observed_at:now}}));
    await page.route("**" + path + "/answers/*/investigation-preview*",route=>route.fulfill({json:{
      tenant_id:conversation.tenant_id,cluster_id:conversation.cluster_id,conversation_id:conversation.id,turn_id:turnId,
      answer_revision_id:answerId,revision:1,mode:"rules_only",investigation_id:investigation.id,resource:null,
      window_state:"missing",window:null,evidence:[{evidence_id:incidentId,state:"expired",window:null}],
      evidence_truncated:false,partial:true,observed_at:now}}));
    await page.goto(routeUrl("/conversations/" + conversation.id,true));
    await expect(page.getByRole("button",{name:"预览调查范围"})).toHaveCount(1);
    await page.getByRole("button",{name:"预览调查范围"}).click();
    await expect(page.getByText(/没有可核实的采集窗口/)).toBeVisible();
    await waitForTool(page,"get_conversation_status");
    const result = await page.evaluate(async ()=>{
      const context = (document as ToolDocument).modelContext;
      const tool = (await context.getTools()).find(item=>item.name==="get_conversation_status")!;
      const signals = (window as unknown as {__sreHttpSignals: unknown[]}).__sreHttpSignals;
      const count=signals.length;
      const encoded=await context.executeTool(tool,{});
      return {encoded,requests:signals.length-count};
    });
    expect(result.requests).toBe(0);
    expect(result.encoded).not.toContain("synthetic-private-answer");
    expect(JSON.parse(result.encoded).investigation_preview).toMatchObject({answer_revision_id:answerId,mode:"rules_only",
      investigation_id:investigation.id,expired_evidence_count:1,available_evidence_count:0,window_state:"missing",partial:true});
  } finally { await http.dispose(); }
});

test("older handoff history keeps outstanding transfers actionable and superseded versions read-only", async ({page, baseURL}) => {
  const http = await installWebMcpData(page, baseURL!);
  const newer = "88000000-0000-4000-8000-000000000001";
  const pending = "88000000-0000-4000-8000-000000000002";
  const row = (id: string, version: number) => ({
    handoff_id: id, event_id: crypto.randomUUID(), version, kind: version === 1 ? "created" : "corrected", occurred_at: demoShiftHandoff.generated_at,
    actor: "previous", notes: { owner: "synthetic-reader", next_check_at: demoShiftHandoff.generated_at,
      open_questions: id, ruled_out: "" }, accepted_at: null, basis: null,
  });
  try {
    await page.route("**/v1/incidents/*/shift-handoffs*", route => {
      const older = new URL(route.request().url()).searchParams.has("before");
      return route.fulfill({json: { tenant_id: demoShiftHandoff.tenant_id, cluster_id: DEMO_CLUSTER_ID,
        incident_id: incidentId, notification_targets: [], targets_truncated: false, current_basis: null,
        next_before: older ? null : newer, versions: older ? [row(newer, 1), row(pending, 1)] : [row(newer, 2)] }});
    });
    await page.goto(routeUrl("/incidents/" + incidentId, true));
    await page.getByRole("button", {name: "查看更早记录"}).click();
    const history = page.locator("#shift-handoffs article");
    await expect(history.filter({hasText: pending}).getByRole("button", {name: "确认接手"})).toBeVisible();
    await expect(history.filter({hasText: newer}).getByRole("button", {name: "确认接手"})).toHaveCount(0);
    await waitForTool(page, "get_incident_summary");
    const snapshot = await page.evaluate(async () => {
      const context = (document as ToolDocument).modelContext;
      const tool = (await context.getTools()).find(item => item.name === "get_incident_summary")!;
      return JSON.parse(await context.executeTool(tool, {}));
    });
    expect(snapshot.handoffs.map((item: {handoff_id: string}) => item.handoff_id)).toEqual([newer, pending]);
  } finally { await http.dispose(); }
});

test("a legacy shift handoff keeps unavailable incident groups unknown", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  try {
    await page.route("**/v1/operations/shift-handoff*", route => route.fulfill({
      json: { ...demoShiftHandoff, incident_activity: undefined },
    }));
    await page.route("**/v1/operations/reports?*", route => route.fulfill({
      json: { ...demoOperationsReport, window: new URL(route.request().url()).searchParams.get("window") },
    }));
    await page.goto(routeUrl("/operations", true));
    await expect(page.getByText("当前服务版本未提供班内结束与待接手分组。")).toBeVisible();
    await waitForTool(page, "get_shift_handoff_summary");
    const snapshot = await page.evaluate(async () => {
      const mc = (document as ToolDocument).modelContext;
      const tool = (await mc.getTools()).find(candidate => candidate.name === "get_shift_handoff_summary")!;
      return JSON.parse(await mc.executeTool(tool, {}));
    });
    expect(snapshot).toMatchObject({ partial: true, ended_incident_count: null,
      awaiting_acknowledgement_count: null, truncated_groups: null });
  } finally { await http.dispose(); }
});

test("the two human-only routes publish no tools and changing route or signing out revokes discovery", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  try {
    await page.goto(routeUrl("/incidents"));
    await waitForTool(page, "list_incident_queue");
    const old = await page.evaluateHandle(async () => (await (document as ToolDocument).modelContext.getTools())[0]);
    await page.locator('nav a[href^="/changes?"]').first().click();
    await expectRevoked(page, old);
    await page.goto(routeUrl(manual[1]));
    await expect(page.locator("main form").first()).toBeVisible();
    expect(await discover(page)).toEqual([]);
    await page.goto(routeUrl("/incidents"));
    await waitForTool(page, "list_incident_queue");
    await http.unload();
    await expect.poll(() => discover(page)).toEqual([]);
    await expect(page.locator(".incident-inbox-timeline")).toHaveCount(0);
  } finally { await http.dispose(); }
});

test("an operator losing the selected cluster cannot receive a pending HTTP queue result", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  try {
    await page.goto(routeUrl("/incidents", true));
    await expect(page.locator(".incident-inbox-detail")).toHaveCount(2);
    await waitForTool(page, "list_incident_queue");
    const hold = http.holdNext(call => call.url.pathname === "/v1/operations/duty-queue/incidents");
    const call = page.evaluate(async () => {
      const mc = (document as ToolDocument).modelContext;
      const [tool] = await mc.getTools();
      try { await mc.executeTool(tool, {}); return "returned"; }
      catch { return "discarded"; }
    });
    await hold.entered;
    // Same UI and URL, new tenant and allowed cluster set from the OIDC lifecycle.
    await http.publish(oidcUser("different-operator"));
    await hold.release();
    expect(await call).toBe("discarded");
    await expect.poll(() => discover(page)).toEqual([]);
    await expect(page.locator(".incident-inbox-detail")).toHaveCount(0);
  } finally { await http.dispose(); }
});

test.describe("manual pages without browser support", () => {
  for (const [locale, group, next, previous, mode, all] of [
    ["en-US", "Critical unacknowledged", "Next page", "Previous page", "Duty time range", "All dates ·"],
    ["zh-CN", "严重未接手", "下一页", "上一页", "值班时间范围", "全部日期 ·"],
  ] as const) {
    test("duty snapshots preserve keyboard paging and the detail return in " + locale, async ({ page, baseURL }) => {
      const http = await installWebMcpData(page, baseURL!, locale);
      try {
        const id = (n: number) => "33333333-3333-4333-8333-" + String(n).padStart(12, "0");
        const token = (n: number) => "dq1." + id(1000 + n);
        const now = Date.now();
        const observed = new Date(now).toISOString();
        const calls: URLSearchParams[] = [];
        await page.route("**/v1/operations/duty-queue?*", async route => {
          const query = new URL(route.request().url()).searchParams;
          calls.push(query);
          const cursor = query.get("cursor");
          const tail = cursor === token(3);
          const unrestricted = query.get("mode") === "all";
          const indexes = tail ? [9] : [1,2,3,4,5,6,7,8];
          await route.fulfill({ json: {
            schema_version: "rocketmq-sre.duty-queue.v1", cluster_id: DEMO_CLUSTER_ID, view: "overview",
            mode: query.get("mode"), history: false, observed_at: observed,
            window_start: unrestricted ? null : new Date(now - 86_400_000).toISOString(),
            window_end: unrestricted ? null : observed, expires_at: new Date(now + 120_000).toISOString(),
            first_cursor: cursor ? token(2) : token(1), next_cursor: tail ? null : token(3),
            ...(query.get("compare") === "true" && { has_updates: true }),
            incidents_cursor: token(4), partial: false, warnings: [],
            counts: [{ group: "critical_unacked", total: 9, carry_over: false, first_cursor: token(2) }],
            items: indexes.map(n => ({
              id: n === 9 ? incidentId : id(n), title: "Duty item " + n, status: "new", kind: "incident",
              group: "critical_unacked", severity: "critical", updated_at: observed, due_at: null,
              resource: "topic/demo", owner: "operator", carry_over: false, diagnosis_summary: null,
            })),
          } });
        });
        await page.goto("/?cluster_id=" + DEMO_CLUSTER_ID);
        const rows = page.locator(".duty-results tbody tr");
        await expect(rows).toHaveCount(8);
        const titles = await rows.getByRole("link").allTextContents();
        expect(calls[0].get("mode")).toBe("follow");
        await page.getByRole("link", { name: new RegExp(group + ".*9") }).focus();
        await page.keyboard.press("Enter");
        await expect(page).toHaveURL(/\/incidents\?.*duty_group=critical_unacked/);
        await expect(rows).toHaveCount(8);
        await expect(rows.getByRole("link")).toHaveText(titles);
        expect(calls.at(-1)?.get("cursor")).toBe(token(2));
        await page.getByRole("button", { name: next, exact: true }).focus();
        await page.keyboard.press("Enter");
        const ninth = page.getByRole("link", { name: "Duty item 9" });
        await expect(ninth).toBeVisible();
        expect(page.url()).not.toContain("dq1.");
        await page.evaluate(() => window.dispatchEvent(new Event("focus")));
        await expect(page.getByText(locale === "en-US" ? /New results available/ : /有新结果/)).toBeVisible();
        await expect(ninth).toBeVisible();
        expect(calls.at(-1)?.get("compare")).toBe("true");
        expect(calls.at(-1)?.get("cursor")).toBe(token(3));
        await ninth.focus();
        await page.keyboard.press("Enter");
        await expect(page).toHaveURL(new RegExp("/incidents/" + incidentId));
        expect(new URL(page.url()).searchParams.get("window_end")).toBe(observed);
        await page.goBack();
        await expect(ninth).toBeVisible();
        expect(calls.at(-1)?.get("cursor")).toBe(token(3));
        await page.getByRole("button", { name: previous, exact: true }).focus();
        await page.keyboard.press("Enter");
        await expect(rows).toHaveCount(8);
        await page.getByRole("combobox", { name: mode }).selectOption("all");
        await expect(page.getByText(all, { exact: false })).toBeVisible();
        await expect.poll(() => calls.at(-1)?.get("mode")).toBe("all");
        expect(page.url()).not.toContain("dq1.");
      } finally { await http.dispose(); }
    });
  }

  for (const [locale, width, none, unknown] of [
    ["zh-CN", 390, "尚无修订", "修订数未知"],
    ["en-US", 1280, "No revisions", "Revision count unknown"],
  ] as const) {
    test(`incident summaries distinguish two revisions, zero and unknown in ${locale}`, async ({ page, baseURL }) => {
      await page.setViewportSize({ width, height: 844 });
      const http = await installWebMcpData(page, baseURL!, locale);
      try {
        const snapshot = dutyPage();
        const [first, second] = snapshot.items;
        await page.route("**" + dutyPath + "?*", route => route.fulfill({ json: {
          ...snapshot, items: [first,
            { incident: second.incident, diagnosis_summary: { revision_count: 0, latest_diagnosis_partial: null,
              observed_at: null, valid_until: null, source_gaps: ["no_diagnosis"] } },
            { incident: { ...second.incident, id: "30000000-0000-4000-8000-000000000099" }, diagnosis_summary: null }],
        }}));
        await page.goto(routeUrl("/incidents", true));
        const counts = page.locator(".incident-inbox-counts span:last-child");
        await expect(counts).toHaveCount(3);
        await expect(counts.filter({ hasText: none }).locator("b")).toHaveText("0");
        await expect(counts.getByText("2", { exact: true })).toBeVisible();
        await expect(counts.filter({ hasText: unknown })).toBeVisible();
        expect(http.calls.filter(call => call.url.pathname.startsWith("/v1/incidents/"))).toHaveLength(0);
        const link = page.locator(".incident-inbox-detail").first();
        await link.focus();
        await page.keyboard.press("Enter");
        await expect(page).toHaveURL(/\/incidents\/[a-f0-9-]+/);
      } finally { await http.dispose(); }
    });
  }

  for (const [route, name, ,mode] of cases) {
    test(name + " keeps its desktop route usable", async ({ page, baseURL }) => {
      const http = await installWebMcpData(page, baseURL!);
      try {
        await page.goto(routeUrl(route, mode === "http"));
        expect(await page.evaluate(() => typeof (document as ToolDocument).modelContext?.registerTool)).toBe("undefined");
        await expect(page.locator("main").getByRole("heading").first()).toBeVisible();
        await expect(page.getByRole("navigation", { name: "Workspaces" }).getByRole("link").first()).toBeVisible();
      } finally { await http.dispose(); }
    });
  }
});

test("registration rejection preserves manual navigation, filters and incident detail", async ({ page, baseURL }) => {
  const http = await installWebMcpData(page, baseURL!);
  try {
    await page.addInitScript(() => {
      const context = (document as ToolDocument).modelContext;
      Object.defineProperty(context, "registerTool", { value: async () => { throw new DOMException("Denied", "NotAllowedError"); } });
    });
    await page.goto(routeUrl("/incidents"));
    const filter = page.getByRole("searchbox");
    await filter.fill("orders");
    const visible = page.locator(".incident-inbox-detail");
    await expect(visible).toHaveCount(1);
    expect(await discover(page)).toEqual([]);
    await visible.click();
    await expect(page).toHaveURL(new RegExp("/incidents/" + incidentId));
    await expect(page.locator(".incident-summary")).toBeVisible();
    expect(await discover(page)).toEqual([]);
  } finally { await http.dispose(); }
});
