import { dutyQueryParameters, validDutyPage } from "./dutyQueue";
import type { ApiRequestContext } from "@/auth/AuthContext";
import { createKnowledgeClient, type KnowledgeSreApi } from "./knowledgeClient";
import { isDiagnosisReceipt } from "./diagnosisReceipt";

import type {
  AssetSnapshot,
  ActionItem,
  ActionItemPage,
  ActionItemPatchRequest,
  AutonomyOperationalReport,
  AutonomyOperationalReportQuery,
  AutonomyFreezeView,
  AutonomyKillSwitchView,
  AutonomyOutcomePage,
  AutonomyOutcomeQuery,
  AutonomyScopeKey,
  AutonomyScopePage,
  AutonomyScopeView,
  AutonomyTransitionRequest,
  CapabilityCatalogResponse,
  CapabilitySnapshot,
  ClusterSummary,
  ClusterForecastReport,
  CollectionEnvelope,
  DutyIncidentPage,
  DutyQueuePage,
  DutyQueueQuery,
  AnswerInvestigationPreview,
  CreateInvestigationRequest,
  ConversationView,
  ConversationCancelResult,
  ConversationTurnPage,
  ConversationTurnRequest,
  ConversationStreamEvent,
  ConversationTurnView,
  CoverageMatrix,
  CoverageRevisionBinding,
  EvidenceTaskPage,
  EvidenceTaskStoredRead,
  CreateConversationRequest,
  CreatePostmortemRequest,
  CreateInspectionRequest,
  DiagnosisReceipt,
  DrReadinessReport,
  EvidenceRecord,
  FleetHealthQuality,
  FleetHealthReport,
  IncidentTopologyView,
  IncidentOperationRequest,
  IncidentOperationResult,
  IncidentOperationsState,
  IncidentHandoffPage,
  NameserverRouteHistory,
  GithubWorkflowPage,
  IncidentHandoffCommand,
  IncidentHandoffVersion,
  IncidentView,
  InspectionReport,
  InspectionView,
  InvestigationView,
  InvestigationRun,
  InvestigationRunListPage,
  InvestigationRunControls,
  InvestigationRunEventPage,
  SavedInvestigationRunRevision,
  CreateInvestigationRunRequest,
  CreateInvestigationRunResponse,
  InvestigationCommandRequest,
  InvestigationCommandReceipt,
  KnowledgeItem,
  MessageJourney,
  ModelCapabilitiesResponse,
  ModelProfileLifecyclePage,
  ModelProfileLifecycleTransitionRequest,
  ModelProfileLifecycleView,
  ModelProfileRollbackRequest,
  OnboardClusterRequest,
  ClusterOnboardingResponse,
  OperationsAnalyticsQuery,
  OperationsAnalyticsReport,
  OperationsReport,
  OperationsReportWindow,
  Phase2ContractManifest,
  PostmortemPatchRequest,
  PostmortemPublishRequest,
  PostmortemView,
  ClusterHealthReport,
  PromoteInvestigationRequest,
  Recommendation,
  RecommendationDispositionRequest,
  ProviderSmokeResult,
  ServiceStatus,
  SetAutonomyFreezeRequest,
  SetAutonomyKillSwitchRequest,
  ShiftHandoffSummary,
  TopologySnapshot,
  UpgradeReadinessReport,
  WhatIfSimulation,
  WhatIfSimulationRequest,
  WorkflowStreamEvent,
  WorkflowListOptions,
} from "./types";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export interface InvestigationRunListOptions {
  cursor?: string;
  limit?: number;
  start?: string;
  end?: string;
  resourceKind?: string;
  resourceKey?: string;
}

const CONVERSATION_STREAM_SCHEMA =
  "rocketmq-sre.conversation-stream-event.v1";
const MAX_CONVERSATION_SSE_FRAME_BYTES = 256 * 1024;
const conversationEventTypes = new Set([
  "accepted",
  "evidence_ready",
  "diagnosis_ready",
  "answer_delta",
  "preview_reset",
  "completed",
  "cancelled",
  "failed",
]);
const terminalConversationEvents = new Set(["completed", "cancelled", "failed"]);

export class ConversationSseDecoder {
  private buffer = "";
  private lastSequence = 0;
  private terminal = false;

  push(chunk: string): ConversationStreamEvent[] {
    if (this.terminal && chunk.trim()) {
      throw new Error("conversation stream emitted data after its terminal event");
    }
    this.buffer += chunk;
    const events: ConversationStreamEvent[] = [];
    for (;;) {
      const separator = /\r?\n\r?\n/u.exec(this.buffer);
      if (!separator || separator.index === undefined) {
        break;
      }
      const frame = this.buffer.slice(0, separator.index);
      this.buffer = this.buffer.slice(separator.index + separator[0].length);
      if (frame.trim()) {
        events.push(this.decodeFrame(frame));
      }
    }
    if (new TextEncoder().encode(this.buffer).byteLength >= MAX_CONVERSATION_SSE_FRAME_BYTES) {
      throw new Error("conversation SSE frame exceeded its byte bound");
    }
    return events;
  }

  finish(): ConversationStreamEvent[] {
    const trailing = this.buffer;
    this.buffer = "";
    if (!trailing.trim()) {
      return [];
    }
    return [this.decodeFrame(trailing)];
  }

  hasTerminalEvent(): boolean {
    return this.terminal;
  }

  private decodeFrame(frame: string): ConversationStreamEvent {
    if (new TextEncoder().encode(frame).byteLength >= MAX_CONVERSATION_SSE_FRAME_BYTES) {
      throw new Error("conversation SSE frame exceeded its byte bound");
    }
    let eventName: string | undefined;
    const data: string[] = [];
    for (const line of frame.split(/\r?\n/u)) {
      if (!line || line.startsWith(":")) {
        continue;
      }
      if (line.startsWith("event:")) {
        eventName = line.slice("event:".length).trim();
      } else if (line.startsWith("data:")) {
        data.push(line.slice("data:".length).trimStart());
      }
    }
    let candidate: unknown;
    try {
      candidate = JSON.parse(data.join("\n"));
    } catch {
      throw new Error("conversation SSE event contains invalid JSON");
    }
    if (!isConversationStreamEvent(candidate)) {
      throw new Error("conversation SSE event does not match the bounded schema");
    }
    if (candidate.schema_version !== CONVERSATION_STREAM_SCHEMA) {
      throw new Error("conversation SSE schema major is unsupported");
    }
    if (!conversationEventTypes.has(candidate.event_type)) {
      throw new Error("conversation SSE event type is unsupported");
    }
    if (eventName && eventName !== candidate.event_type) {
      throw new Error("conversation SSE event header does not match its payload");
    }
    if (candidate.sequence !== this.lastSequence + 1) {
      throw new Error("conversation SSE sequence is not contiguous");
    }
    if (this.lastSequence === 0 && candidate.event_type !== "accepted") {
      throw new Error("conversation SSE sequence must begin with accepted");
    }
    if (this.terminal) {
      throw new Error("conversation stream emitted a duplicate terminal event");
    }
    if (candidate.event_type === "answer_delta" && typeof candidate.delta !== "string") {
      throw new Error("conversation answer delta is missing");
    }
    this.lastSequence = candidate.sequence;
    this.terminal = terminalConversationEvents.has(candidate.event_type);
    return candidate;
  }
}

function isConversationStreamEvent(value: unknown): value is ConversationStreamEvent {
  if (!value || typeof value !== "object") {
    return false;
  }
  const event = value as Record<string, unknown>;
  return (
    typeof event.schema_version === "string" &&
    Number.isSafeInteger(event.sequence) &&
    (event.sequence as number) > 0 &&
    typeof event.event_type === "string" &&
    typeof event.conversation_id === "string" &&
    typeof event.turn_id === "string" &&
    typeof event.correlation_id === "string" &&
    typeof event.provisional === "boolean" &&
    Array.isArray(event.evidence_ids) &&
    event.evidence_ids.every((id) => typeof id === "string")
  );
}

export interface RequestOptions {
  signal?: AbortSignal;
  auth?: ApiRequestContext;
  method?: "GET" | "POST" | "PATCH";
  body?: unknown;
}

function requestHeaders(options: RequestOptions): Headers {
  const headers = new Headers({ Accept: "application/json" });
  if (options.body !== undefined) {
    headers.set("Content-Type", "application/json");
  }
  if (options.auth) {
    headers.set("Authorization", `Bearer ${options.auth.token}`);
    headers.set("X-RocketMQ-Tenant", options.auth.tenantId);
    headers.set("X-RocketMQ-Clusters", options.auth.clusterIds.join(","));
    headers.set("X-RocketMQ-Subject", options.auth.subject);
  }
  return headers;
}

export async function apiRequest<T>(
  path: string,
  options: RequestOptions = {},
): Promise<T> {
  const response = await fetch(path, {
    method: options.method ?? "GET",
    headers: requestHeaders(options),
    credentials: "same-origin",
    body:
      options.body === undefined ? undefined : JSON.stringify(options.body),
    signal: options.signal,
  });

  if (!response.ok) {
    let code = "source_unavailable";
    let message = `API request failed with ${response.status}`;
    try {
      const body = (await response.json()) as {
        code?: string;
        message?: string;
      };
      code = body.code ?? code;
      message = body.message ?? message;
    } catch {
      // The stable status still gives callers a bounded failure signal.
    }
    throw new ApiError(response.status, code, message);
  }

  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

async function download(
  path: string,
  auth?: ApiRequestContext,
  signal?: AbortSignal,
): Promise<Blob> {
  const response = await fetch(path, {
    headers: requestHeaders({ auth }),
    credentials: "same-origin",
    signal,
  });
  if (!response.ok) {
    throw new ApiError(
      response.status,
      response.status === 403 ? "cluster_not_allowed" : "source_unavailable",
      "operations report download is unavailable",
    );
  }
  return response.blob();
}

async function streamConversationTurn(
  path: string,
  input: ConversationTurnRequest,
  onEvent: (event: ConversationStreamEvent) => void,
  auth?: ApiRequestContext,
  signal?: AbortSignal,
): Promise<ConversationTurnView | undefined> {
  const headers = requestHeaders({ auth, body: input });
  headers.set("Accept", "text/event-stream");
  const response = await fetch(path, {
    method: "POST",
    headers,
    credentials: "same-origin",
    body: JSON.stringify(input),
    signal,
  });
  if (!response.ok) {
    throw new ApiError(
      response.status,
      response.status === 403 ? "cluster_not_allowed" : "source_unavailable",
      "conversation stream is unavailable",
    );
  }
  if (!response.body) {
    throw new ApiError(502, "source_unavailable", "conversation stream body is unavailable");
  }
  const reader = response.body.getReader();
  const text = new TextDecoder();
  const decoder = new ConversationSseDecoder();
  let finalTurn: ConversationTurnView | undefined;
  const consume = (events: ConversationStreamEvent[]) => {
    for (const event of events) {
      onEvent(event);
      if (event.final_turn) {
        finalTurn = event.final_turn;
      }
    }
  };
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      consume(decoder.push(text.decode()));
      consume(decoder.finish());
      break;
    }
    consume(decoder.push(text.decode(value, { stream: true })));
  }
  if (!decoder.hasTerminalEvent()) {
    throw new ApiError(502, "source_unavailable", "conversation stream ended without a terminal event");
  }
  return finalTurn;
}

export function apiQuery(
  path: string,
  values: Record<string, string | undefined>,
): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) {
    if (value) {
      params.set(key, value);
    }
  }
  const suffix = params.toString();
  return suffix ? `${path}?${suffix}` : path;
}

function collection<T>(
  value: CollectionEnvelope<T> | T[],
): CollectionEnvelope<T> {
  return Array.isArray(value)
    ? {
        items: value,
        partial: false,
        warnings: [],
        observed_at: new Date().toISOString(),
      }
    : value;
}

export interface SreApi extends KnowledgeSreApi {
  listClusters: (signal?: AbortSignal) => Promise<ClusterSummary[]>;
  getCluster: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<ClusterSummary>;
  getClusterCapabilities: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CapabilitySnapshot>;
  getCapabilities: (
    signal?: AbortSignal,
  ) => Promise<CapabilityCatalogResponse>;
  getPhase2Contract: (
    signal?: AbortSignal,
  ) => Promise<Phase2ContractManifest>;
  getCoverage: (signal?: AbortSignal, clusterId?: string, binding?: CoverageRevisionBinding) => Promise<CoverageMatrix>;
  getEvidenceTasks: (clusterId: string, binding?: CoverageRevisionBinding, signal?: AbortSignal, window?: EvidenceTaskPage["counting_window"]) => Promise<EvidenceTaskPage>;
  getHealth: (signal?: AbortSignal) => Promise<ServiceStatus>;
  getReadiness: (signal?: AbortSignal) => Promise<ServiceStatus>;
  getClusterSlo: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<ClusterHealthReport>;
  getClusterHealth: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<ClusterHealthReport>;
  getFleetHealth: (
    region?: string,
    signal?: AbortSignal,
  ) => Promise<FleetHealthReport>;
  getFleetHealthQuality: (
    region?: string,
    signal?: AbortSignal,
  ) => Promise<FleetHealthQuality>;
  getClusterForecasts: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<ClusterForecastReport>;
  runSimulation: (
    input: WhatIfSimulationRequest,
    signal?: AbortSignal,
  ) => Promise<WhatIfSimulation>;
  getUpgradeReadiness: (
    clusterId: string,
    targetVersion: string,
    signal?: AbortSignal,
  ) => Promise<UpgradeReadinessReport>;
  getDrReadiness: (
    clusterId: string,
    targetRegion?: string,
    signal?: AbortSignal,
  ) => Promise<DrReadinessReport>;
  onboardCluster: (
    input: OnboardClusterRequest,
    signal?: AbortSignal,
  ) => Promise<ClusterOnboardingResponse>;
  listAssets: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CollectionEnvelope<AssetSnapshot>>;
  getTopology: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<TopologySnapshot>;
  listConversations: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CollectionEnvelope<ConversationView>>;
  getConversation: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<ConversationView>;
  createConversation: (
    input: CreateConversationRequest,
    signal?: AbortSignal,
  ) => Promise<ConversationView>;
  getAnswerPreview: (conversation: string, revision: string, parent?: string, signal?: AbortSignal) => Promise<AnswerInvestigationPreview>;
  createInvestigation: (input: CreateInvestigationRequest, signal?: AbortSignal) => Promise<InvestigationView>;
  listConversationTurns: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<ConversationTurnPage>;
  submitConversationTurn: (
    id: string,
    input: ConversationTurnRequest,
    signal?: AbortSignal,
  ) => Promise<ConversationTurnView>;
  streamConversationTurn: (
    id: string,
    input: ConversationTurnRequest,
    onEvent: (event: ConversationStreamEvent) => void,
    signal?: AbortSignal,
  ) => Promise<ConversationTurnView | undefined>;
  cancelConversationQuery: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<ConversationCancelResult>;
  listInvestigations: (
    clusterId: string,
    signal?: AbortSignal,
    options?: WorkflowListOptions,
  ) => Promise<CollectionEnvelope<InvestigationView>>;
  getInvestigation: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<InvestigationView>;
  listInvestigationRuns: (
    id: string,
    options?: InvestigationRunListOptions,
    signal?: AbortSignal,
  ) => Promise<InvestigationRunListPage>;
  getInvestigationRun: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<InvestigationRun>;
  getInvestigationRunControls: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<InvestigationRunControls>;
  createInvestigationRun: (
    investigationId: string,
    input: CreateInvestigationRunRequest,
    signal?: AbortSignal,
  ) => Promise<CreateInvestigationRunResponse>;
  commandInvestigationRun: (
    id: string,
    input: InvestigationCommandRequest,
    signal?: AbortSignal,
  ) => Promise<InvestigationCommandReceipt>;
  getInvestigationRunEvents: (
    id: string,
    after: string,
    signal?: AbortSignal,
  ) => Promise<InvestigationRunEventPage>;
  getInvestigationRunRevision: (
    id: string,
    revisionId: string,
    signal?: AbortSignal,
  ) => Promise<SavedInvestigationRunRevision>;
  promoteInvestigation: (
    id: string,
    input: PromoteInvestigationRequest,
    signal?: AbortSignal,
  ) => Promise<IncidentView>;
  listIncidents: (
    clusterId: string,
    signal?: AbortSignal,
    options?: WorkflowListOptions,
  ) => Promise<CollectionEnvelope<IncidentView>>;
  listDutyQueue?: (query: DutyQueueQuery, signal?: AbortSignal) => Promise<DutyQueuePage>;
  listDutyIncidents?: (
    clusterId: string,
    signal?: AbortSignal,
    options?: WorkflowListOptions,
  ) => Promise<DutyIncidentPage>;
  getIncident: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<IncidentView>;
  getIncidentTopology: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<IncidentTopologyView>;
  getNameserverRouteHistory: (
    incidentId: string,
    query: { cluster_id: string; topic: string; start: string; end: string },
    signal?: AbortSignal,
  ) => Promise<NameserverRouteHistory>;
  getIncidentOperations: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<IncidentOperationsState>;
  applyIncidentOperation: (
    id: string,
    input: IncidentOperationRequest,
    signal?: AbortSignal,
  ) => Promise<IncidentOperationResult>;
  getGithubWorkflowContext: (kind: "incident" | "investigation", id: string, cluster: string, signal?: AbortSignal) => Promise<GithubWorkflowPage>;
  getIncidentHandoffs: (id: string, before?: string, signal?: AbortSignal) => Promise<IncidentHandoffPage>;
  applyIncidentHandoff: (id: string, input: IncidentHandoffCommand, signal?: AbortSignal) => Promise<IncidentHandoffVersion>;
  getShiftHandoff: (
    clusterId?: string,
    signal?: AbortSignal,
  ) => Promise<ShiftHandoffSummary>;
  getOperationsReport: (
    window: OperationsReportWindow,
    clusterId?: string,
    signal?: AbortSignal,
  ) => Promise<OperationsReport>;
  downloadOperationsReport: (
    window: OperationsReportWindow,
    format: "markdown" | "html",
    clusterId?: string,
    signal?: AbortSignal,
  ) => Promise<Blob>;
  createPostmortem: (
    incidentId: string,
    input?: CreatePostmortemRequest,
    signal?: AbortSignal,
  ) => Promise<PostmortemView>;
  getPostmortem: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<PostmortemView>;
  patchPostmortem: (
    id: string,
    input: PostmortemPatchRequest,
    signal?: AbortSignal,
  ) => Promise<PostmortemView>;
  publishPostmortem: (
    id: string,
    input: PostmortemPublishRequest,
    signal?: AbortSignal,
  ) => Promise<PostmortemView>;
  listActionItems: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<ActionItemPage>;
  patchActionItem: (
    id: string,
    input: ActionItemPatchRequest,
    signal?: AbortSignal,
  ) => Promise<ActionItem>;
  diagnoseIncident: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<DiagnosisReceipt>;
  listInspections: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CollectionEnvelope<InspectionView>>;
  getInspection: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<InspectionView>;
  createInspection: (
    input: CreateInspectionRequest,
    signal?: AbortSignal,
  ) => Promise<InspectionView>;
  runInspection: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<InspectionView>;
  getInspectionReport: (
    id: string,
    format: "markdown" | "html",
    signal?: AbortSignal,
  ) => Promise<InspectionReport>;
  listRecommendations: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CollectionEnvelope<Recommendation>>;
  dispositionRecommendation: (
    id: string,
    input: RecommendationDispositionRequest,
    signal?: AbortSignal,
  ) => Promise<Recommendation>;
  listEvidence: (
    clusterId: string,
    signal?: AbortSignal,
    target?: EvidenceTaskStoredRead,
  ) => Promise<CollectionEnvelope<EvidenceRecord>>;
  getEvidence: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<EvidenceRecord>;
  getEvidenceContent: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<unknown>;
  getMessageJourney: (
    clusterId: string,
    traceOrMessageId: string,
    signal?: AbortSignal,
  ) => Promise<MessageJourney>;
  listKnowledge: (
    clusterId: string,
    signal?: AbortSignal,
  ) => Promise<CollectionEnvelope<KnowledgeItem>>;
  getModelCapabilities: (
    signal?: AbortSignal,
  ) => Promise<ModelCapabilitiesResponse>;
  listModelProfileLifecycles: (
    signal?: AbortSignal,
  ) => Promise<ModelProfileLifecyclePage>;
  transitionModelProfileLifecycle: (
    id: string,
    input: ModelProfileLifecycleTransitionRequest,
    signal?: AbortSignal,
  ) => Promise<ModelProfileLifecycleView>;
  rollbackModelProfile: (
    id: string,
    input: ModelProfileRollbackRequest,
    signal?: AbortSignal,
  ) => Promise<ModelProfileLifecycleView>;
  runModelProfileSmoke: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<ProviderSmokeResult>;
  listAutonomyOutcomes: (
    query: AutonomyOutcomeQuery,
    signal?: AbortSignal,
  ) => Promise<AutonomyOutcomePage>;
  listAutonomyScopes: (
    clusterId: string,
    limit?: number,
    signal?: AbortSignal,
  ) => Promise<AutonomyScopePage>;
  transitionAutonomyScope: (
    scope: AutonomyScopeKey,
    input: AutonomyTransitionRequest,
    signal?: AbortSignal,
  ) => Promise<AutonomyScopeView>;
  setAutonomyFreeze: (
    input: SetAutonomyFreezeRequest,
    signal?: AbortSignal,
  ) => Promise<AutonomyFreezeView>;
  setAutonomyKillSwitch: (
    input: SetAutonomyKillSwitchRequest,
    signal?: AbortSignal,
  ) => Promise<AutonomyKillSwitchView>;
  getAutonomyOperationalReport: (
    query: AutonomyOperationalReportQuery,
    signal?: AbortSignal,
  ) => Promise<AutonomyOperationalReport>;
  getOperationsAnalytics: (
    query: OperationsAnalyticsQuery,
    signal?: AbortSignal,
  ) => Promise<OperationsAnalyticsReport>;
  subscribeWorkflowEvents: (
    onEvent: (event: WorkflowStreamEvent) => void,
    signal: AbortSignal,
  ) => Promise<void>;
}

export function createHttpSreApi(auth?: ApiRequestContext): SreApi {
  const get = <T>(path: string, signal?: AbortSignal) =>
    apiRequest<T>(path, { auth, signal });
  const post = <T>(path: string, body: unknown, signal?: AbortSignal) =>
    apiRequest<T>(path, { auth, body, method: "POST", signal });
  const patch = <T>(path: string, body: unknown, signal?: AbortSignal) =>
    apiRequest<T>(path, { auth, body, method: "PATCH", signal });

  return {
    ...createKnowledgeClient(auth),
    listClusters: (signal) => get<ClusterSummary[]>("/v1/clusters", signal),
    getCluster: (clusterId, signal) =>
      get<ClusterSummary>(
        `/v1/clusters/${encodeURIComponent(clusterId)}`,
        signal,
      ),
    getClusterCapabilities: (clusterId, signal) =>
      get<CapabilitySnapshot>(
        `/v1/clusters/${encodeURIComponent(clusterId)}/capabilities`,
        signal,
      ),
    getCapabilities: (signal) =>
      get<CapabilityCatalogResponse>("/v1/capabilities", signal),
    getPhase2Contract: (signal) =>
      get<Phase2ContractManifest>(
        "/v1/capabilities/phase2-contract",
        signal,
      ),
    getEvidenceTasks: (clusterId, binding, signal, window) =>
      get<EvidenceTaskPage>(apiQuery("/v1/capabilities/evidence-tasks", { cluster_id: clusterId, investigation_id: binding?.investigationId,
        revision_id: binding?.revisionId, window_start: window?.start, window_end: window?.end }), signal),
    getCoverage: (signal, clusterId, binding) =>
      get<CoverageMatrix>(apiQuery("/v1/capabilities/coverage", { cluster_id: clusterId, investigation_id: binding?.investigationId, revision_id: binding?.revisionId }), signal),
    getHealth: (signal) => get<ServiceStatus>("/healthz", signal),
    getReadiness: (signal) => get<ServiceStatus>("/readyz", signal),
    getClusterSlo: (clusterId, signal) =>
      get<ClusterHealthReport>(
        `/v1/clusters/${encodeURIComponent(clusterId)}/slo`,
        signal,
      ),
    getClusterHealth: (clusterId, signal) =>
      get<ClusterHealthReport>(
        `/v1/clusters/${encodeURIComponent(clusterId)}/health`,
        signal,
      ),
    getFleetHealth: (region, signal) =>
      get<FleetHealthReport>(
        apiQuery("/v1/fleet/health", { region }),
        signal,
      ),
    getFleetHealthQuality: (region, signal) =>
      get<FleetHealthQuality>(
        apiQuery("/v1/fleet/health/quality", { region }),
        signal,
      ),
    getClusterForecasts: (clusterId, signal) =>
      get<ClusterForecastReport>(
        `/v1/clusters/${encodeURIComponent(clusterId)}/forecasts`,
        signal,
      ),
    runSimulation: (input, signal) =>
      post<WhatIfSimulation>("/v1/simulations", input, signal),
    getUpgradeReadiness: (clusterId, targetVersion, signal) =>
      get<UpgradeReadinessReport>(
        apiQuery(
          `/v1/clusters/${encodeURIComponent(clusterId)}/readiness/upgrade`,
          { target_version: targetVersion },
        ),
        signal,
      ),
    getDrReadiness: (clusterId, targetRegion, signal) =>
      get<DrReadinessReport>(
        apiQuery(
          `/v1/clusters/${encodeURIComponent(clusterId)}/readiness/dr`,
          { target_region: targetRegion },
        ),
        signal,
      ),
    onboardCluster: (input, signal) =>
      post<ClusterOnboardingResponse>("/v1/clusters/onboard", input, signal),
    listAssets: async (clusterId, signal) =>
      collection(
        await get<CollectionEnvelope<AssetSnapshot> | AssetSnapshot[]>(
          apiQuery("/v1/assets", { cluster_id: clusterId }),
          signal,
        ),
      ),
    getTopology: (clusterId, signal) =>
      get<TopologySnapshot>(
        apiQuery("/v1/topology", { cluster_id: clusterId }),
        signal,
      ),
    listConversations: async (clusterId, signal) =>
      collection(
        await get<CollectionEnvelope<ConversationView> | ConversationView[]>(
          apiQuery("/v1/conversations", { cluster_id: clusterId }),
          signal,
        ),
      ),
    getConversation: (id, signal) =>
      get<ConversationView>(
        `/v1/conversations/${encodeURIComponent(id)}`,
        signal,
      ),
    createConversation: (input, signal) =>
      post<ConversationView>("/v1/conversations", input, signal),
    getAnswerPreview: (id, revision, parent, signal) =>
      get<AnswerInvestigationPreview>(apiQuery(`/v1/conversations/${encodeURIComponent(id)}/answers/${encodeURIComponent(revision)}/investigation-preview`,
        {investigation_id: parent}), signal),
    createInvestigation: (input, signal) => post<InvestigationView>("/v1/investigations", input, signal),
    listConversationTurns: (id, signal) =>
      get<ConversationTurnPage>(
        `/v1/conversations/${encodeURIComponent(id)}/turns`,
        signal,
      ),
    submitConversationTurn: (id, input, signal) =>
      post<ConversationTurnView>(
        `/v1/conversations/${encodeURIComponent(id)}/turns`,
        input,
        signal,
      ),
    streamConversationTurn: (id, input, onEvent, signal) =>
      streamConversationTurn(
        `/v1/conversations/${encodeURIComponent(id)}/turns/stream`,
        input,
        onEvent,
        auth,
        signal,
      ),
    cancelConversationQuery: (id, signal) =>
      post<ConversationCancelResult>(
        `/v1/conversations/${encodeURIComponent(id)}/cancel`,
        undefined,
        signal,
      ),
    listInvestigations: async (clusterId, signal, options) =>
      collection(
        await get<CollectionEnvelope<InvestigationView> | InvestigationView[]>(
          apiQuery("/v1/investigations", {
            cluster_id: clusterId,
            cursor: options?.cursor,
            limit: options?.limit?.toString(),
          }),
          signal,
        ),
      ),
    getInvestigation: (id, signal) =>
      get<InvestigationView>(
        `/v1/investigations/${encodeURIComponent(id)}`,
        signal,
      ),
    listInvestigationRuns: (id, options, signal) =>
      get<InvestigationRunListPage>(
        apiQuery(`/v1/investigations/${encodeURIComponent(id)}/runs`, {
          cursor: options?.cursor,
          limit: options?.limit?.toString(),
          start: options?.start,
          end: options?.end,
          resource_kind: options?.resourceKind,
          resource_key: options?.resourceKey,
        }),
        signal,
      ),
    getInvestigationRun: (id, signal) =>
      get<InvestigationRun>(`/v1/investigation-runs/${encodeURIComponent(id)}`, signal),
    getInvestigationRunControls: (id, signal) =>
      get<InvestigationRunControls>(`/v1/investigation-runs/${encodeURIComponent(id)}/controls`, signal),
    createInvestigationRun: (id, input, signal) =>
      post<CreateInvestigationRunResponse>(`/v1/investigations/${encodeURIComponent(id)}/runs`, input, signal),
    commandInvestigationRun: (id, input, signal) =>
      post<InvestigationCommandReceipt>(`/v1/investigation-runs/${encodeURIComponent(id)}/commands`, input, signal),
    getInvestigationRunEvents: (id, after, signal) =>
      get<InvestigationRunEventPage>(
        apiQuery(`/v1/investigation-runs/${encodeURIComponent(id)}/events`, { after, limit: "50" }),
        signal,
      ),
    getInvestigationRunRevision: (id, revisionId, signal) =>
      get<SavedInvestigationRunRevision>(
        `/v1/investigation-runs/${encodeURIComponent(id)}/revisions/${encodeURIComponent(revisionId)}`,
        signal,
      ),
    promoteInvestigation: (id, input, signal) =>
      post<IncidentView>(
        `/v1/investigations/${encodeURIComponent(id)}/promote`,
        input,
        signal,
      ),
    listDutyQueue: async (query, signal) => {
      const params = dutyQueryParameters(query);
      if (!params) throw new ApiError(400, "invalid_request", "Invalid duty query.");
      const page = await get<DutyQueuePage>(apiQuery("/v1/operations/duty-queue", params), signal);
      if (!validDutyPage(page, query)) {
        throw new ApiError(502, "source_unavailable", "Invalid duty queue response.");
      }
      return page;
    },
    listDutyIncidents: async (clusterId, signal, options) => {
      const { cursor, limit } = options ?? {};
      if ((cursor !== undefined && !cursor.startsWith("duty.")) ||
        (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 200))) {
        throw new ApiError(400, "invalid_request", "Invalid duty queue page.");
      }
      const page = await get<DutyIncidentPage>(
        apiQuery("/v1/operations/duty-queue/incidents", { cluster_id: clusterId, cursor, limit: limit?.toString() }),
        signal,
      );
      if (page?.schema_version !== "rocketmq-sre.duty-incidents.v1" ||
        !Number.isFinite(Date.parse(page.observed_at)) || !Number.isFinite(Date.parse(page.expires_at)) ||
        (page.first_cursor != null && (typeof page.first_cursor !== "string" || !page.first_cursor.startsWith("duty."))) ||
        (page.next_cursor !== null && (typeof page.next_cursor !== "string" || !page.next_cursor.startsWith("duty."))) ||
        typeof page.partial !== "boolean" || !Array.isArray(page.items)) {
        throw new ApiError(502, "source_unavailable", "Invalid duty queue response.");
      }
      return page;
    },
    listIncidents: async (clusterId, signal, options) =>
      collection(
        await get<CollectionEnvelope<IncidentView> | IncidentView[]>(
          apiQuery("/v1/incidents", {
            cluster_id: clusterId,
            cursor: options?.cursor,
            limit: options?.limit?.toString(),
          }),
          signal,
        ),
      ),
    getIncident: (id, signal) =>
      get<IncidentView>(`/v1/incidents/${encodeURIComponent(id)}`, signal),
    getNameserverRouteHistory: (id, query, signal) =>
      get<NameserverRouteHistory>(apiQuery(`/v1/incidents/${encodeURIComponent(id)}/nameserver-route-history`, query), signal),
    getIncidentTopology: (id, signal) =>
      get<IncidentTopologyView>(
        `/v1/incidents/${encodeURIComponent(id)}/topology`,
        signal,
      ),
    getIncidentOperations: (id, signal) =>
      get<IncidentOperationsState>(
        `/v1/incidents/${encodeURIComponent(id)}/operations`,
        signal,
      ),
    applyIncidentOperation: (id, input, signal) =>
      post<IncidentOperationResult>(
        `/v1/incidents/${encodeURIComponent(id)}/operations`,
        input,
        signal,
      ),
    getGithubWorkflowContext: (kind, id, cluster, signal) =>
      get<GithubWorkflowPage>(apiQuery("/v1/integrations/github-actions/observations", {
        cluster_id: cluster, incident_id: kind === "incident" ? id : undefined, investigation_id: kind === "investigation" ? id : undefined,
      }), signal),
    getIncidentHandoffs: (id, before, signal) =>
      get<IncidentHandoffPage>(apiQuery(`/v1/incidents/${encodeURIComponent(id)}/shift-handoffs`, { before }), signal),
    applyIncidentHandoff: (id, input, signal) =>
      post<IncidentHandoffVersion>(`/v1/incidents/${encodeURIComponent(id)}/shift-handoffs`, input, signal),
    getShiftHandoff: (clusterId, signal) =>
      get<ShiftHandoffSummary>(
        apiQuery("/v1/operations/shift-handoff", {
          cluster_id: clusterId,
        }),
        signal,
      ),
    getOperationsReport: (window, clusterId, signal) =>
      get<OperationsReport>(
        apiQuery("/v1/operations/reports", {
          cluster_id: clusterId,
          window,
          format: "json",
        }),
        signal,
      ),
    downloadOperationsReport: (window, format, clusterId, signal) =>
      download(
        apiQuery("/v1/operations/reports", {
          cluster_id: clusterId,
          window,
          format,
        }),
        auth,
        signal,
      ),
    createPostmortem: (incidentId, input = {}, signal) =>
      post<PostmortemView>(
        `/v1/incidents/${encodeURIComponent(incidentId)}/postmortems`,
        input,
        signal,
      ),
    getPostmortem: (id, signal) =>
      get<PostmortemView>(
        `/v1/postmortems/${encodeURIComponent(id)}`,
        signal,
      ),
    patchPostmortem: (id, input, signal) =>
      patch<PostmortemView>(
        `/v1/postmortems/${encodeURIComponent(id)}`,
        input,
        signal,
      ),
    publishPostmortem: (id, input, signal) =>
      post<PostmortemView>(
        `/v1/postmortems/${encodeURIComponent(id)}/publish`,
        input,
        signal,
      ),
    listActionItems: (clusterId, signal) =>
      get<ActionItemPage>(
        apiQuery("/v1/action-items", { cluster_id: clusterId }),
        signal,
      ),
    patchActionItem: (id, input, signal) =>
      patch<ActionItem>(
        `/v1/action-items/${encodeURIComponent(id)}`,
        input,
        signal,
      ),
    diagnoseIncident: async (id, signal) => {
      const receipt = await post<unknown>(
        `/v1/incidents/${encodeURIComponent(id)}/diagnose`,
        {},
        signal,
      );
      if (!isDiagnosisReceipt(receipt, id)) {
        throw new ApiError(
          502,
          "invalid_diagnosis_receipt",
          "Diagnosis result could not be verified",
        );
      }
      return receipt;
    },
    listInspections: async (clusterId, signal) =>
      collection(
        await get<CollectionEnvelope<InspectionView> | InspectionView[]>(
          apiQuery("/v1/inspections", { cluster_id: clusterId }),
          signal,
        ),
      ),
    getInspection: (id, signal) =>
      get<InspectionView>(
        `/v1/inspections/${encodeURIComponent(id)}`,
        signal,
      ),
    createInspection: (input, signal) =>
      post<InspectionView>("/v1/inspections", input, signal),
    runInspection: (id, signal) =>
      post<InspectionView>(
        `/v1/inspections/${encodeURIComponent(id)}/run`,
        {},
        signal,
      ),
    getInspectionReport: (id, format, signal) =>
      get<InspectionReport>(
        apiQuery(`/v1/inspections/${encodeURIComponent(id)}/report`, {
          format,
        }),
        signal,
      ),
    listRecommendations: async (clusterId, signal) =>
      collection(
        await get<CollectionEnvelope<Recommendation> | Recommendation[]>(
          apiQuery("/v1/recommendations", { cluster_id: clusterId }),
          signal,
        ),
      ),
    dispositionRecommendation: (id, input, signal) =>
      post<Recommendation>(
        `/v1/recommendations/${encodeURIComponent(id)}/disposition`,
        input,
        signal,
      ),
    listEvidence: async (clusterId, signal, target) =>
      evidenceCollection(
        await get<EvidencePage | EvidenceRecord[]>(
          apiQuery("/v1/evidence", { cluster_id: clusterId, source: target?.source, resource: target?.resource,
            observed_from: target?.window.start, observed_to: target?.window.end, limit: target?.limit.toString() }),
          signal,
        ),
      ),
    getEvidence: (id, signal) =>
      get<EvidenceRecord>(
        `/v1/evidence/${encodeURIComponent(id)}`,
        signal,
      ),
    getEvidenceContent: (id, signal) =>
      get<unknown>(
        `/v1/evidence/${encodeURIComponent(id)}/content`,
        signal,
      ),
    getMessageJourney: (clusterId, traceOrMessageId, signal) =>
      get<MessageJourney>(
        apiQuery("/v1/message-journeys", {
          cluster_id: clusterId,
          query: traceOrMessageId,
        }),
        signal,
      ),
    listKnowledge: async (clusterId, signal) =>
      collection(
        await get<CollectionEnvelope<KnowledgeItem> | KnowledgeItem[]>(
          apiQuery("/v1/knowledge", { cluster_id: clusterId }),
          signal,
        ),
      ),
    getModelCapabilities: (signal) =>
      get<ModelCapabilitiesResponse>("/v1/models/capabilities", signal),
    listModelProfileLifecycles: (signal) =>
      get<ModelProfileLifecyclePage>(
        "/v1/models/profiles/lifecycle",
        signal,
      ),
    transitionModelProfileLifecycle: (id, input, signal) =>
      post<ModelProfileLifecycleView>(
        `/v1/models/profiles/${encodeURIComponent(id)}/lifecycle`,
        input,
        signal,
      ),
    rollbackModelProfile: (id, input, signal) =>
      post<ModelProfileLifecycleView>(
        `/v1/models/profiles/${encodeURIComponent(id)}/rollback`,
        input,
        signal,
      ),
    runModelProfileSmoke: (id, signal) =>
      post<ProviderSmokeResult>(
        `/v1/models/profiles/${encodeURIComponent(id)}/smoke`,
        undefined,
        signal,
      ),
    listAutonomyOutcomes: (query, signal) =>
      get<AutonomyOutcomePage>(
        apiQuery("/v1/autonomy/outcomes", {
          cluster_id: query.clusterId,
          action: query.action,
          class: query.class,
          from: query.from,
          until: query.until,
          limit:
            query.limit === undefined ? undefined : String(query.limit),
        }),
        signal,
      ),
    listAutonomyScopes: (clusterId, limit = 100, signal) =>
      get<AutonomyScopePage>(
        apiQuery("/v1/autonomy/scopes", {
          cluster_id: clusterId,
          limit: String(limit),
        }),
        signal,
      ),
    transitionAutonomyScope: (scope, input, signal) =>
      post<AutonomyScopeView>(
        apiQuery("/v1/autonomy/transitions", {
          cluster_id: scope.clusterId,
          action: scope.action,
          action_version: scope.actionVersion,
        }),
        input,
        signal,
      ),
    setAutonomyFreeze: (input, signal) =>
      post<AutonomyFreezeView>(
        "/v1/autonomy/freezes",
        input,
        signal,
      ),
    setAutonomyKillSwitch: (input, signal) =>
      post<AutonomyKillSwitchView>(
        "/v1/autonomy/kill-switches",
        input,
        signal,
      ),
    getAutonomyOperationalReport: (query, signal) =>
      get<AutonomyOperationalReport>(
        apiQuery("/v1/autonomy/reports", {
          period: query.period,
          anchor: query.anchor,
          cluster_id: query.clusterId,
        }),
        signal,
      ),
    getOperationsAnalytics: (query, signal) =>
      get<OperationsAnalyticsReport>(
        apiQuery("/v1/operations/analytics", {
          period: query.period,
          anchor: query.anchor,
          cluster_id: query.clusterId,
          scenario: query.scenario,
          provider_family: query.providerFamily,
          model_family: query.modelFamily,
          action_id: query.actionId,
        }),
        signal,
      ),
    subscribeWorkflowEvents: (onEvent, signal) =>
      streamWorkflowEvents(auth, onEvent, signal),
  };
}

async function streamWorkflowEvents(
  auth: ApiRequestContext | undefined,
  onEvent: (event: WorkflowStreamEvent) => void,
  signal: AbortSignal,
) {
  const response = await fetch("/v1/events/stream", {
    headers: new Headers({
      ...Object.fromEntries(requestHeaders({ auth }).entries()),
      Accept: "text/event-stream",
    }),
    credentials: "same-origin",
    signal,
  });
  if (!response.ok || !response.body) {
    throw new ApiError(
      response.status,
      response.status === 403 ? "cluster_not_allowed" : "source_unavailable",
      "workflow event stream is unavailable",
    );
  }

  const reader = response.body
    .pipeThrough(new TextDecoderStream())
    .getReader();
  let buffer = "";
  while (!signal.aborted) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    buffer += value;
    const frames = buffer.split(/\r?\n\r?\n/);
    buffer = frames.pop() ?? "";
    for (const frame of frames) {
      const event = parseWorkflowSseFrame(frame);
      if (event) {
        onEvent(event);
      }
    }
  }
}

export function parseWorkflowSseFrame(
  frame: string,
): WorkflowStreamEvent | undefined {
  const lines = frame.split(/\r?\n/);
  const eventId = lines
    .find((line) => line.startsWith("id:"))
    ?.slice(3)
    .trim();
  const data = lines
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).trim())
    .join("\n");
  if (!data) {
    return undefined;
  }
  const event = JSON.parse(data) as WorkflowStreamEvent;
  return eventId ? { ...event, event_id: eventId } : event;
}

interface EvidencePage {
  items: EvidenceRecord[];
  next_cursor?: string;
  partial: boolean;
}

function evidenceCollection(
  value: EvidencePage | EvidenceRecord[],
): CollectionEnvelope<EvidenceRecord> {
  if (Array.isArray(value)) {
    return collection(value);
  }
  return {
    ...value,
    warnings: value.partial ? ["evidence_page_partial"] : [],
    observed_at:
      value.items
        .map((item) => item.observed_at)
        .sort()
        .at(-1) ?? new Date().toISOString(),
  };
}

export function listClusters(
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<ClusterSummary[]> {
  return createHttpSreApi(auth).listClusters(signal);
}

export function getCluster(
  clusterId: string,
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<ClusterSummary> {
  return createHttpSreApi(auth).getCluster(clusterId, signal);
}

export function getClusterCapabilities(
  clusterId: string,
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<CapabilitySnapshot> {
  return createHttpSreApi(auth).getClusterCapabilities(clusterId, signal);
}

export function getCapabilities(
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<CapabilityCatalogResponse> {
  return createHttpSreApi(auth).getCapabilities(signal);
}

export function getCoverage(
  signal?: AbortSignal,
  auth?: ApiRequestContext,
  clusterId?: string,
  binding?: CoverageRevisionBinding,
): Promise<CoverageMatrix> {
  return createHttpSreApi(auth).getCoverage(signal, clusterId, binding);
}

export function getHealth(
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<ServiceStatus> {
  return createHttpSreApi(auth).getHealth(signal);
}

export function getReadiness(
  signal?: AbortSignal,
  auth?: ApiRequestContext,
): Promise<ServiceStatus> {
  return createHttpSreApi(auth).getReadiness(signal);
}

export function stateLabel(state: ClusterSummary["state"]): string {
  const labels: Record<ClusterSummary["state"], string> = {
    pending: "待接入",
    handshaking: "握手中",
    ready_read_only: "只读就绪",
    read_only_degraded: "只读降级",
    rejected: "已拒绝",
    offboarded: "已下线",
  };
  return labels[state];
}
