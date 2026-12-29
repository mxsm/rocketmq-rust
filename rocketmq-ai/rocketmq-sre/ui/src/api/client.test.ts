import { afterEach, describe, expect, it, vi } from "vitest";
import receipts from "../../../tests/fixtures/diagnosis/receipts.v1.json";

import {
  ConversationSseDecoder,
  createHttpSreApi,
  parseWorkflowSseFrame,
  stateLabel,
} from "./client";

afterEach(() => {
  vi.restoreAllMocks();
});

it("reads regional fleet quality with the caller's abort signal", async () => {
  const send = vi.spyOn(globalThis, "fetch").mockResolvedValue(Response.json({ clusters: [] }));
  const signal = new AbortController().signal;
  await createHttpSreApi().getFleetHealthQuality("cn/shanghai", signal);
  expect(send).toHaveBeenCalledWith(
    "/v1/fleet/health/quality?region=cn%2Fshanghai",
    expect.objectContaining({ method: "GET", signal }),
  );
});

describe("incident diagnosis receipts", () => {
  const { synchronous, queued, unknownVersion, inconclusive, partial } = receipts;
  const { incident_id: id, revision } = synchronous;

  it.each([synchronous, queued, inconclusive, partial])(
    "recognizes $schema_version through the scoped POST",
    async (receipt) => {
      const send = vi.spyOn(globalThis, "fetch").mockResolvedValue(Response.json(receipt));
      const signal = new AbortController().signal;
      await expect(createHttpSreApi().diagnoseIncident(id, signal)).resolves.toEqual(receipt);
      expect(send).toHaveBeenCalledTimes(1);
      expect(send).toHaveBeenCalledWith(
        `/v1/incidents/${id}/diagnose`,
        expect.objectContaining({ method: "POST", body: "{}", signal }),
      );
    },
  );

  it.each([
    ["unknown version", unknownVersion],
    ["wrong incident", { ...synchronous, incident_id: revision.id }],
    ["other revision owner", { ...synchronous, revision: { ...revision, incident_id: revision.id } }],
    ["other queued incident", { ...queued, incident_id: revision.id }],
    ["missing budget field", { ...synchronous, budget: { ...synchronous.budget, tool_calls_used: undefined } }],
    ["absent revision id", { ...synchronous, revision: { ...revision, id: undefined } }],
    ["invalid revision", { ...synchronous, revision: { ...revision, revision: 0 } }],
    ["invalid time", { ...synchronous, revision: { ...revision, created_at: "2026" } }],
    ["extra field", { ...queued, extra: true }],
    ["unknown mode", { ...synchronous, mode: "unknown" }],
    ["ambiguous completion", { ...synchronous, status: "queued" }],
    ["ambiguous dispatch", { ...queued, revision }],
    ["invalid dispatch", { ...queued, status: "completed" }],
    ["missing correlation", { ...queued, correlation_id: null }],
    ["executable response", { ...synchronous, execution_eligible: true }],
    ["empty response", null],
  ])("rejects %s without replaying the POST", async (_, receipt) => {
    const send = vi.spyOn(globalThis, "fetch").mockResolvedValue(Response.json(receipt));
    await expect(createHttpSreApi().diagnoseIncident(id)).rejects.toMatchObject({
      status: 502, code: "invalid_diagnosis_receipt",
    });
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("does not retry a lost response or conceal an authorization failure", async () => {
    const send = vi.spyOn(globalThis, "fetch")
      .mockRejectedValueOnce(new TypeError("network interrupted"))
      .mockResolvedValueOnce(Response.json(receipts.forbidden, { status: 403 }));
    const api = createHttpSreApi();
    await expect(api.diagnoseIncident(id)).rejects.toThrow("network interrupted");
    expect(send).toHaveBeenCalledTimes(1);
    await expect(api.diagnoseIncident(id)).rejects.toMatchObject({ status: 403 });
    expect(send).toHaveBeenCalledTimes(2);
  });
});

describe("incident pagination", () => {
  it("keeps duty scope, time and cursor protocol separate from the legacy lists", async () => {
    const request = {
      cluster_id: "10000000-0000-4000-8000-000000000001", mode: "absolute", history: true, view: "incidents",
      owner: "ops/team+1", status: "resolved", resource: "topic/a+b", severity: "critical",
      from: "2026-12-26T00:00:00.000Z", to: "2026-12-27T00:00:00.000Z",
      cursor: "dq1.20000000-0000-4000-8000-000000000001",
    } as const;
    const response = {
      schema_version: "rocketmq-sre.duty-queue.v1", mode: request.mode, view: request.view, history: true,
      cluster_id: request.cluster_id, window_start: request.from, window_end: request.to, observed_at: request.to,
      expires_at: "2026-12-27T00:02:00.000Z", partial: false, warnings: [], counts: [], items: [],
      first_cursor: request.cursor, incidents_cursor: request.cursor, next_cursor: null,
    };
    const http = vi.spyOn(globalThis, "fetch").mockImplementation(async () => Response.json(response));
    const read = createHttpSreApi().listDutyQueue!;
    const signal = new AbortController().signal;
    const extra = { ...request, tenant_id: "untrusted", subject: "untrusted" };
    await expect(read(extra, signal)).resolves.toEqual(response);
    const url = new URL(String(http.mock.calls[0][0]), "http://localhost");
    expect(url.pathname).toBe("/v1/operations/duty-queue");
    expect(Object.fromEntries(url.searchParams)).toEqual({ ...request, history: "true" });
    expect(http.mock.calls[0][1]?.signal).toBe(signal);
    for (const invalid of [{ cursor: "duty.page" }, { limit: 201 }, { from: undefined }, { compare: true }]) {
      await expect(read({ ...request, ...invalid })).rejects.toMatchObject({ status: 400 });
    }
    expect(http).toHaveBeenCalledTimes(1);
    const probe = { ...request, mode: "follow" as const, from: undefined, to: undefined, compare: true };
    await expect(read({ ...probe, cursor: undefined })).rejects.toMatchObject({ status: 400 });
    http.mockResolvedValueOnce(Response.json({ ...response, mode: "follow", has_updates: false }));
    await expect(read(probe)).resolves.toMatchObject({ has_updates: false });
    const parameters = new URL(String(http.mock.calls[1][0]), "http://localhost").searchParams;
    expect(parameters.get("cursor")).toBe(request.cursor);
    expect(parameters.get("compare")).toBe("true");
    const live = {
      ...probe, status: undefined, history: false, compare: false, cursor: undefined, preserve_cursor: request.cursor,
    };
    for (const invalid of [{ cursor: request.cursor }, { history: true }, { compare: true }, { preserve_cursor: "bad" }]) {
      await expect(read({ ...live, ...invalid })).rejects.toMatchObject({ status: 400 });
    }
    http.mockResolvedValueOnce(Response.json({ ...response, mode: "follow", history: false }));
    await read(live);
    const tool = new URL(String(http.mock.lastCall?.[0]), "http://localhost").searchParams;
    expect(tool.get("preserve_cursor")).toBe(request.cursor);
    expect(tool.has("cursor")).toBe(false);
    for (const change of [{ cluster_id: "other" }, { mode: "all" }, { next_cursor: "legacy" }, { counts: null }, { has_updates: "yes" }]) {
      http.mockResolvedValueOnce(Response.json({ ...response, ...change }));
      await expect(read(request)).rejects.toMatchObject({ status: 502 });
    }
  });

  it("reads scoped duty pages with opaque cursors and rejects mixed protocols", async () => {
    const cursor = "duty.opaque+/=";
    const page = {
      schema_version: "rocketmq-sre.duty-incidents.v1",
      items: [], first_cursor: "duty.start", next_cursor: cursor, partial: false, warnings: [],
      observed_at: "2026-12-01T10:00:00Z", expires_at: "2026-12-01T10:05:00Z",
    };
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () =>
      new Response(JSON.stringify(page)),
    );
    const read = createHttpSreApi().listDutyIncidents!;
    const { signal } = new AbortController();
    expect(await read("cluster/id", signal)).toEqual(page);
    await read("cluster/id", signal, { cursor, limit: 200 });
    for (const options of [{ limit: 0 }, { limit: 201 }, { cursor: "legacy" }]) {
      await expect(read("cluster/id", signal, options)).rejects.toMatchObject({ status: 400 });
    }
    expect(fetchMock).toHaveBeenCalledTimes(2);
    const url = new URL(String(fetchMock.mock.calls[1][0]), "http://localhost");
    expect(url.pathname).toBe("/v1/operations/duty-queue/incidents");
    expect(Object.fromEntries(url.searchParams)).toEqual({ cluster_id: "cluster/id", cursor, limit: "200" });
    expect(fetchMock.mock.calls[1][1]?.signal).toBe(signal);
    page.next_cursor = "legacy";
    await expect(read("cluster/id", signal)).rejects.toMatchObject({ status: 502 });
    page.next_cursor = cursor;
    page.first_cursor = "legacy";
    await expect(read("cluster/id", signal)).rejects.toMatchObject({ status: 502 });
    page.first_cursor = "duty.start";
    page.schema_version = "invalid";
    await expect(read("cluster/id", signal)).rejects.toMatchObject({ status: 502 });
  });

  it("keeps the legacy query and forwards only explicit page options", async () => {
    const cursor = "67fda870-8e3f-45e5-9a7d-05b17f92e061";
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () =>
      new Response(JSON.stringify({
        items: [], next_cursor: cursor, partial: true, warnings: [], observed_at: "2026-12-01T10:00:00Z",
      })),
    );
    const api = createHttpSreApi();
    const { signal } = new AbortController();
    const first = await api.listIncidents("cluster/id", signal);
    expect(first).toMatchObject({ next_cursor: cursor, partial: true });
    await api.listIncidents("cluster/id", signal, { cursor, limit: 50 });
    const urls = fetchMock.mock.calls.map(([input]) => new URL(String(input), "http://localhost"));
    expect(urls[0].pathname).toBe("/v1/incidents");
    expect(Object.fromEntries(urls[0].searchParams)).toEqual({ cluster_id: "cluster/id" });
    expect(Object.fromEntries(urls[1].searchParams)).toEqual({ cluster_id: "cluster/id", cursor, limit: "50" });
    expect(fetchMock.mock.calls.every(([, init]) => init?.signal === signal)).toBe(true);
  });
});

describe("stateLabel", () => {
  it("uses bounded run discovery filters and closed control endpoints with the caller's AbortSignal", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () => new Response("{}", { headers: { "Content-Type": "application/json" } }));
    const api = createHttpSreApi();
    const controller = new AbortController();
    await api.listInvestigationRuns("investigation/id", { cursor: "opaque+/cursor", limit: 20, start: "2026-11-14T09:00:00.123456789Z", end: "2026-11-14T10:00:00Z", resourceKind: "consumer_group", resourceKey: "workers/a" }, controller.signal);
    const target = new URL(String(fetchMock.mock.calls[0][0]), "http://localhost");
    expect(target.pathname).toBe("/v1/investigations/investigation%2Fid/runs");
    expect(target.searchParams.get("cursor")).toBe("opaque+/cursor");
    expect(target.searchParams.get("start")).toBe("2026-11-14T09:00:00.123456789Z");
    expect(target.searchParams.get("resource_kind")).toBe("consumer_group");
    expect(target.searchParams.get("resource_key")).toBe("workers/a");
    await api.getInvestigationRunControls("run/id", controller.signal);
    await api.getInvestigationRunEvents("run/id", "9007199254740993", controller.signal);
    await api.getInvestigationRunRevision("run/id", "revision/id", controller.signal);
    expect(String(fetchMock.mock.calls[1][0])).toBe("/v1/investigation-runs/run%2Fid/controls");
    expect(String(fetchMock.mock.calls[2][0])).toContain("after=9007199254740993&limit=50");
    expect(String(fetchMock.mock.calls[3][0])).toBe("/v1/investigation-runs/run%2Fid/revisions/revision%2Fid");
    expect(fetchMock.mock.calls.every(([, init]) => init?.signal === controller.signal)).toBe(true);
  });
  it("preserves investigation cursor metadata and the legacy signal argument", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(JSON.stringify({
      items: [], next_cursor: "next-id", partial: true, warnings: [], observed_at: "2026-11-12T10:00:00Z",
    })));
    const api = createHttpSreApi();
    const controller = new AbortController();
    const response = await api.listInvestigations("cluster/id", controller.signal, { cursor: "cursor/id", limit: 50 });
    const target = new URL(String(fetchMock.mock.calls[0][0]), "http://localhost");
    expect(target.searchParams.get("cluster_id")).toBe("cluster/id");
    expect(target.searchParams.get("cursor")).toBe("cursor/id");
    expect(target.searchParams.get("limit")).toBe("50");
    expect(fetchMock.mock.calls[0][1]?.signal).toBe(controller.signal);
    expect(response.next_cursor).toBe("next-id");
  });
  it("encodes optional cluster and saved-revision coverage scope without changing the legacy call", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () => new Response(JSON.stringify({}), { status: 200, headers: { "Content-Type": "application/json" } }));
    const api = createHttpSreApi({ token: "test", tenantId: "tenant", clusterIds: ["cluster/id"], subject: "reader", roles: ["rocketmq:read"] });
    await api.getCoverage();
    await api.getCoverage(undefined, "cluster/id", { investigationId: "investigation/id", revisionId: "revision/id" });
    expect(String(fetchMock.mock.calls[0][0])).toBe("/v1/capabilities/coverage");
    const target = new URL(String(fetchMock.mock.calls[1][0]), "http://localhost");
    expect(target.searchParams.get("cluster_id")).toBe("cluster/id");
    expect(target.searchParams.get("investigation_id")).toBe("investigation/id");
    expect(target.searchParams.get("revision_id")).toBe("revision/id");
  });
  it("renders every onboarding state without exposing implementation names", () => {
    expect(stateLabel("pending")).toBe("待接入");
    expect(stateLabel("handshaking")).toBe("握手中");
    expect(stateLabel("ready_read_only")).toBe("只读就绪");
    expect(stateLabel("read_only_degraded")).toBe("只读降级");
    expect(stateLabel("rejected")).toBe("已拒绝");
    expect(stateLabel("offboarded")).toBe("已下线");
  });

  it("uses bounded conversational metric query routes", async () => {
    const fetchMock = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () =>
        new Response(JSON.stringify({}), {
          headers: { "Content-Type": "application/json" },
          status: 200,
        }),
      );
    const api = createHttpSreApi({
      token: "bounded-test-token",
      tenantId: "tenant-1",
      clusterIds: ["cluster-1"],
      subject: "test-operator",
      roles: ["rocketmq:read"],
    });

    await api.listConversationTurns("conversation/id");
    await api.submitConversationTurn("conversation/id", {
      question: "Show current rocketmq_broker_up",
      resource: "metrics/instant/rocketmq_broker_up",
      window_seconds: 300,
    });
    await api.cancelConversationQuery("conversation/id");

    expect(fetchMock.mock.calls.map(([input]) => String(input))).toEqual([
      "/v1/conversations/conversation%2Fid/turns",
      "/v1/conversations/conversation%2Fid/turns",
      "/v1/conversations/conversation%2Fid/cancel",
    ]);
    expect(fetchMock.mock.calls[0]?.[1]?.method).toBe("GET");
    expect(fetchMock.mock.calls[1]?.[1]?.method).toBe("POST");
    expect(fetchMock.mock.calls[2]?.[1]?.method).toBe("POST");
    expect(fetchMock.mock.calls[2]?.[1]?.body).toBeUndefined();
  });

  it("uses the versioned workflow, evidence and Phase 2 contract routes", async () => {
    const fetchMock = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () =>
        new Response(JSON.stringify({}), {
          headers: { "Content-Type": "application/json" },
          status: 200,
        }),
      );
    const api = createHttpSreApi({
      token: "bounded-test-token",
      tenantId: "tenant-1",
      clusterIds: ["cluster/id"],
      subject: "test-operator",
      roles: ["rocketmq:read"],
    });

    await api.promoteInvestigation("investigation/id", {
      reason: "bounded reason",
    });
    await api.runInspection("inspection/id");
    await api.getInspectionReport("inspection/id", "markdown");
    await api.dispositionRecommendation("recommendation/id", {
      status: "promoted",
      reason: "operator confirmed",
      promote_to: "incident",
    });
    await api.getEvidence("evidence/id");
    await api.getEvidenceContent("evidence/id");
    await api.listKnowledge("cluster/id");
    await api.getPhase2Contract();
    await api.getClusterSlo("cluster/id");
    await api.getClusterHealth("cluster/id");
    await api.getFleetHealth("cn/shanghai");
    await api.getIncidentTopology("incident/id");
    await api.createPostmortem("incident/id", {});
    await api.patchPostmortem("postmortem/id", {
      summary: "operator edit",
      human_confirmed: true,
    });
    await api.publishPostmortem("postmortem/id", {
      human_confirmed: true,
      owner: "test-operator",
      component: "broker",
      rocketmq_version_range: "*",
      review_due_at: "2027-01-01T00:00:00Z",
    });
    await api.listActionItems("cluster/id");
    await api.patchActionItem("action/id", {
      status: "in_progress",
      owner: "test-operator",
      evidence_ids: [],
    });
    await api.listModelProfileLifecycles();
    await api.transitionModelProfileLifecycle("profile/id", {
      target_state: "certified",
      expected_revision: 2,
      reason_code: "operator.certified",
      operator_confirmed: true,
    });
    await api.rollbackModelProfile("profile/id", {
      expected_revision: 3,
      reason_code: "operator.rollback",
      operator_confirmed: true,
    });
    await api.runModelProfileSmoke("profile/id");
    await api.listAutonomyOutcomes({
      clusterId: "cluster/id",
      action: "proxy.restart_one.v1",
      class: "success",
      from: "2026-07-01T00:00:00Z",
      until: "2026-08-01T00:00:00Z",
      limit: 25,
    });
    await api.getAutonomyOperationalReport({
      period: "monthly",
      anchor: "2026-07-15T08:30:00Z",
      clusterId: "cluster/id",
    });
    await api.getOperationsAnalytics({
      period: "monthly",
      anchor: "2026-07-15T08:30:00Z",
      clusterId: "cluster/id",
      scenario: "consumer_lag",
      providerFamily: "deepseek",
      modelFamily: "deepseek-chat",
      actionId: "proxy.restart_one.v1",
    });

    expect(
      fetchMock.mock.calls.map(([input]) => String(input)),
    ).toEqual([
      "/v1/investigations/investigation%2Fid/promote",
      "/v1/inspections/inspection%2Fid/run",
      "/v1/inspections/inspection%2Fid/report?format=markdown",
      "/v1/recommendations/recommendation%2Fid/disposition",
      "/v1/evidence/evidence%2Fid",
      "/v1/evidence/evidence%2Fid/content",
      "/v1/knowledge?cluster_id=cluster%2Fid",
      "/v1/capabilities/phase2-contract",
      "/v1/clusters/cluster%2Fid/slo",
      "/v1/clusters/cluster%2Fid/health",
      "/v1/fleet/health?region=cn%2Fshanghai",
      "/v1/incidents/incident%2Fid/topology",
      "/v1/incidents/incident%2Fid/postmortems",
      "/v1/postmortems/postmortem%2Fid",
      "/v1/postmortems/postmortem%2Fid/publish",
      "/v1/action-items?cluster_id=cluster%2Fid",
      "/v1/action-items/action%2Fid",
      "/v1/models/profiles/lifecycle",
      "/v1/models/profiles/profile%2Fid/lifecycle",
      "/v1/models/profiles/profile%2Fid/rollback",
      "/v1/models/profiles/profile%2Fid/smoke",
      "/v1/autonomy/outcomes?cluster_id=cluster%2Fid&action=proxy.restart_one.v1&class=success&from=2026-07-01T00%3A00%3A00Z&until=2026-08-01T00%3A00%3A00Z&limit=25",
      "/v1/autonomy/reports?period=monthly&anchor=2026-07-15T08%3A30%3A00Z&cluster_id=cluster%2Fid",
      "/v1/operations/analytics?period=monthly&anchor=2026-07-15T08%3A30%3A00Z&cluster_id=cluster%2Fid&scenario=consumer_lag&provider_family=deepseek&model_family=deepseek-chat&action_id=proxy.restart_one.v1",
    ]);
    const healthHeaders = new Headers(
      fetchMock.mock.calls[9]?.[1]?.headers,
    );
    expect(healthHeaders.get("Authorization")).toBe(
      "Bearer bounded-test-token",
    );
    expect(healthHeaders.get("X-RocketMQ-Tenant")).toBe("tenant-1");
    expect(healthHeaders.get("X-RocketMQ-Clusters")).toBe(
      "cluster/id",
    );
    expect(
      JSON.parse(
        String(
          (fetchMock.mock.calls[3]?.[1] as RequestInit | undefined)?.body,
        ),
      ),
    ).toMatchObject({
      status: "promoted",
      promote_to: "incident",
    });
    expect(fetchMock.mock.calls[13]?.[1]?.method).toBe("PATCH");
    expect(fetchMock.mock.calls[16]?.[1]?.method).toBe("PATCH");
    expect(fetchMock.mock.calls[18]?.[1]?.method).toBe("POST");
    expect(fetchMock.mock.calls[19]?.[1]?.method).toBe("POST");
    expect(fetchMock.mock.calls[20]?.[1]?.method).toBe("POST");
    expect(
      JSON.parse(
        String(
          (fetchMock.mock.calls[18]?.[1] as RequestInit | undefined)
            ?.body,
        ),
      ),
    ).toMatchObject({
      target_state: "certified",
      expected_revision: 2,
      operator_confirmed: true,
    });
    expect(fetchMock.mock.calls[20]?.[1]?.body).toBeUndefined();
  });

  it("uses fixed operator routes for scoped autonomy lifecycle controls", async () => {
    const fetchMock = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () =>
        new Response(JSON.stringify({}), {
          headers: { "Content-Type": "application/json" },
          status: 200,
        }),
      );
    const api = createHttpSreApi({
      token: "bounded-test-token",
      tenantId: "tenant-1",
      clusterIds: ["cluster/id"],
      subject: "test-operator",
      roles: ["operator"],
    });

    await api.listAutonomyScopes("cluster/id", 25);
    await api.transitionAutonomyScope(
      {
        clusterId: "cluster/id",
        action: "observability.logger_level_ttl.v1",
        actionVersion: "1.0.0",
      },
      {
        target_mode: "autonomous",
        reason: "production owner accepted bounded promotion",
        owner_confirmed: true,
        owner_approval_ref: "approval://change/cab-2042",
      },
    );
    await api.setAutonomyFreeze({
      cluster_id: "cluster/id",
      action: "observability.logger_level_ttl.v1",
      action_version: "1.0.0",
      active: true,
      reason: "maintenance window",
      starts_at: "2026-08-07T08:00:00Z",
      expires_at: "2026-08-07T10:00:00Z",
    });
    await api.setAutonomyKillSwitch({
      cluster_id: "cluster/id",
      action: "observability.logger_level_ttl.v1",
      action_version: "1.0.0",
      active: true,
      reason: "operator emergency stop",
    });

    expect(fetchMock.mock.calls.map(([input]) => String(input))).toEqual([
      "/v1/autonomy/scopes?cluster_id=cluster%2Fid&limit=25",
      "/v1/autonomy/transitions?cluster_id=cluster%2Fid&action=observability.logger_level_ttl.v1&action_version=1.0.0",
      "/v1/autonomy/freezes",
      "/v1/autonomy/kill-switches",
    ]);
    expect(fetchMock.mock.calls.map(([, init]) => init?.method)).toEqual([
      "GET",
      "POST",
      "POST",
      "POST",
    ]);
    expect(
      JSON.parse(String(fetchMock.mock.calls[1]?.[1]?.body)),
    ).toEqual({
      target_mode: "autonomous",
      reason: "production owner accepted bounded promotion",
      owner_confirmed: true,
      owner_approval_ref: "approval://change/cab-2042",
    });
  });

  it("parses backend SSE payloads with an optional transport event id", () => {
    const data = {
      tenant_id: "tenant",
      cluster_id: "cluster",
      aggregate_type: "inspection",
      aggregate_id: "inspection",
      event_type: "inspection_created",
      payload: { status: "scheduled" },
      correlation_id: "correlation",
      occurred_at: "2026-07-27T08:42:10Z",
    };

    expect(
      parseWorkflowSseFrame(`event: inspection_created\ndata: ${JSON.stringify(data)}`),
    ).toEqual(data);
    expect(
      parseWorkflowSseFrame(
        `id: stream-42\nevent: inspection_created\ndata: ${JSON.stringify(data)}`,
      ),
    ).toMatchObject({ event_id: "stream-42", payload: data.payload });
  });

  it("decodes bounded conversational events across UTF-8 transport chunks", () => {
    const decoder = new ConversationSseDecoder();
    const accepted = {
      schema_version: "rocketmq-sre.conversation-stream-event.v1",
      sequence: 1,
      event_type: "accepted",
      conversation_id: "conversation",
      turn_id: "turn",
      correlation_id: "correlation",
      provisional: false,
      evidence_ids: [],
    };
    const delta = {
      ...accepted,
      sequence: 2,
      event_type: "answer_delta",
      provisional: true,
      delta: "Broker 正常",
    };
    const payload = [accepted, delta]
      .map(
        (event) =>
          `event: ${event.event_type}\ndata: ${JSON.stringify(event)}\n\n`,
      )
      .join("");

    expect(decoder.push(payload.slice(0, 37))).toEqual([]);
    expect(decoder.push(payload.slice(37))).toEqual([accepted, delta]);
  });

  it("rejects out-of-order, unknown-major and duplicate terminal conversation events", () => {
    const event = {
      schema_version: "rocketmq-sre.conversation-stream-event.v1",
      sequence: 2,
      event_type: "accepted",
      conversation_id: "conversation",
      turn_id: "turn",
      correlation_id: "correlation",
      provisional: false,
      evidence_ids: [],
    };

    expect(() =>
      new ConversationSseDecoder().push(
        `event: accepted\ndata: ${JSON.stringify(event)}\n\n`,
      ),
    ).toThrow("sequence");
    expect(() =>
      new ConversationSseDecoder().push(
        `event: accepted\ndata: ${JSON.stringify({
          ...event,
          sequence: 1,
          schema_version: "rocketmq-sre.conversation-stream-event.v2",
        })}\n\n`,
      ),
    ).toThrow("schema");

    const accepted = { ...event, sequence: 1 };
    const terminal = { ...event, event_type: "cancelled" };
    const decoder = new ConversationSseDecoder();
    decoder.push(
      `event: accepted\ndata: ${JSON.stringify(accepted)}\n\n`,
    );
    decoder.push(
      `event: cancelled\ndata: ${JSON.stringify(terminal)}\n\n`,
    );
    expect(() =>
      decoder.push(
        `event: cancelled\ndata: ${JSON.stringify({
          ...terminal,
          sequence: 3,
        })}\n\n`,
      ),
    ).toThrow("terminal");
  });

  it("rejects oversized conversational SSE frames", () => {
    const decoder = new ConversationSseDecoder();

    expect(() => decoder.push(`data: ${"x".repeat(256 * 1024)}`)).toThrow(
      "bound",
    );
  });
});
