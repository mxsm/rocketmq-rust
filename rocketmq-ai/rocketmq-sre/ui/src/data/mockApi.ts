import { ApiError, type SreApi } from "@/api/client";

import type {
  ActionItem,
  ActionItemPatchRequest,
  AutonomyMode,
  AutonomyScopeView,
  AutonomyTransitionRequest,
  CollectionEnvelope,
  ConversationCancelResult,
  ConversationTurnPage,
  ConversationTurnView,
  ConversationView,
  IncidentTopologyView,
  IncidentOperationRequest,
  IncidentOperationResult,
  IncidentView,
  InspectionView,
  InvestigationDiagnosisRevision,
  InvestigationView,
  PostmortemPatchRequest,
  PostmortemPublishRequest,
  PostmortemView,
  Recommendation,
} from "@/api/types";
import type { ApiRequestContext } from "@/auth/AuthContext";
import {
  demoCapabilities,
  demoCatalog,
  demoClusters,
  demoCoverage,
} from "@/data/demo";

import {
  DEMO_CLUSTER_ID,
  DEMO_TENANT_ID,
  envelope,
  phase1Assets,
  phase1Conversations,
  phase1Evidence,
  phase1Incidents,
  phase1Inspections,
  phase1Investigations,
  phase1Knowledge,
  phase1MessageJourney,
  phase1Recommendations,
  phase1Topology,
  phase1WorkflowEvents,
} from "./phase1Demo";
import {
  demoClusterHealth,
  demoFleetHealth,
  demoFleetHealthQuality,
} from "./phase2HealthDemo";
import {
  demoDrReadiness,
  demoForecastReport,
  demoSimulation,
  demoUpgradeReadiness,
} from "./phase2ForecastDemo";
import {
  emptyAutonomyReport,
  phase4AutonomyOutcomes,
  phase4OperationsAnalytics,
  phase4AutonomyReports,
} from "./phase4AutonomyDemo";
import { phase4AutonomyScopes } from "./phase4AutonomySettingsDemo";
import { createModelLifecycleMock } from "./modelLifecycleMock";
import { createKnowledgeMock } from "./knowledgeMock";
import { createEvidenceQualityDemo, demoCapabilityQuality } from "./evidenceQualityDemo";
import { phase4ModelCapabilities } from "./phase4ModelDemo";
import {
  demoIncidentOperations,
  demoOperationsReport,
  demoShiftHandoff,
} from "./phase2OperationsDemo";

const WAIT_MS = 90;
const SECURITY_QUALIFICATION_MARKER = "[qualification:prompt-injection]";
const SECURITY_QUALIFICATION_PREVIEW = "UNTRUSTED_PREVIEW_MUST_BE_DISCARDED";
const mockPostmortems: PostmortemView[] = [];
const mockActionItems: ActionItem[] = [];

function wait(signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException("Aborted", "AbortError"));
      return;
    }
    const timer = window.setTimeout(resolve, WAIT_MS);
    signal?.addEventListener(
      "abort",
      () => {
        window.clearTimeout(timer);
        reject(new DOMException("Aborted", "AbortError"));
      },
      { once: true },
    );
  });
}

async function manualRunServiceUnavailable(): Promise<never> {
  throw new ApiError(503, "run_service_unavailable", "Run service unavailable");
}

function clone<T>(value: T): T {
  return structuredClone(value);
}

function requireOperator(auth?: ApiRequestContext) {
  if (auth && !auth.roles.includes("operator")) {
    throw new ApiError(
      403,
      "autonomy_authority_required",
      "autonomy operation requires operator authority",
    );
  }
}

function validateBoundedReason(reason: string) {
  if (!reason.trim() || reason.length > 512) {
    throw new ApiError(
      400,
      "invalid_autonomy_reason",
      "autonomy reason must be non-empty and bounded",
    );
  }
}

function validateAutonomyTransition(
  scope: AutonomyScopeView,
  input: AutonomyTransitionRequest,
) {
  const current = scope.lifecycle.mode;
  const target = input.target_mode;
  const validTargets: Record<AutonomyMode, AutonomyMode[]> = {
    disabled: ["shadow"],
    shadow: ["supervised", "paused", "disabled"],
    supervised: ["autonomous", "paused", "disabled"],
    autonomous: ["paused", "disabled"],
    paused: ["shadow", "supervised", "disabled"],
  };
  if (!validTargets[current].includes(target)) {
    throw new ApiError(
      409,
      "invalid_autonomy_transition",
      "autonomy lifecycle transition is not allowed",
    );
  }
  validateBoundedReason(input.reason ?? "");
  if (
    (target === "supervised" || target === "autonomous") &&
    !input.owner_confirmed
  ) {
    throw new ApiError(
      409,
      "owner_confirmation_required",
      "autonomy promotion requires action owner confirmation",
    );
  }
  if (target === "autonomous") {
    const reference = input.owner_approval_ref;
    if (!reference) {
      throw new ApiError(
        400,
        "owner_approval_ref_required",
        "Autonomous promotion requires an owner approval reference",
      );
    }
    if (!isBoundedApprovalReference(reference)) {
      throw new ApiError(
        400,
        "invalid_owner_approval_ref",
        "owner approval reference must use the bounded approval format",
      );
    }
    const qualification = scope.qualification;
    if (
      !qualification.autonomous_cohort ||
      !qualification.autonomous_observation_window_met ||
      qualification.qualified_supervised_successes <
        scope.policy.min_supervised_successes ||
      qualification.unresolved_unknown >
        scope.policy.max_unresolved_unknown ||
      qualification.recent_rollbacks > scope.policy.max_recent_rollbacks
    ) {
      throw new ApiError(
        409,
        "invalid_autonomy_transition",
        "autonomous promotion qualification is incomplete",
      );
    }
  } else if (input.owner_approval_ref) {
    throw new ApiError(
      400,
      "owner_approval_ref_not_applicable",
      "owner approval reference is accepted only for Autonomous promotion",
    );
  }
}

function isBoundedApprovalReference(reference: string) {
  const suffix = reference.startsWith("approval://")
    ? reference.slice("approval://".length)
    : "";
  return (
    reference.length <= 160 &&
    suffix.length >= 3 &&
    !suffix.includes("..") &&
    !suffix.includes("//") &&
    /^[a-z0-9](?:[a-z0-9._/-]*[a-z0-9])$/u.test(suffix)
  );
}

function unavailable(resource: string): never {
  throw new ApiError(404, "source_unavailable", `${resource} is unavailable`);
}

function mockDiagnosticPack(resource: string) {
  if (resource.includes("consumer") || resource.includes("lag")) {
    return "consumer-lag.v2";
  }
  if (resource.includes("flush")) {
    return "store-pressure.v1";
  }
  if (resource.includes("ha_replication")) {
    return "broker-ha.v1";
  }
  if (resource.includes("topic")) {
    return "namesrv-route.v1";
  }
  return "broker-health.v1";
}

export function createMockSreApi(auth?: ApiRequestContext): SreApi {
  const qualityDemo = createEvidenceQualityDemo();
  const clusters = clone(demoClusters);
  const conversations = clone(phase1Conversations.items);
  const conversationTurns = new Map<string, ConversationTurnView[]>();
  const investigations = [...clone(phase1Investigations.items), ...qualityDemo.investigations];
  const incidents = clone(phase1Incidents.items);
  const inspections = clone(phase1Inspections.items);
  const recommendations = clone(phase1Recommendations.items);
  const evidence = [...clone(phase1Evidence.items), ...qualityDemo.evidence];
  const postmortems = mockPostmortems;
  const actionItems = mockActionItems;
  const incidentOperations = clone(demoIncidentOperations);
  const modelLifecycle = createModelLifecycleMock();
  const autonomyScopes = clone(phase4AutonomyScopes.items);

  const scope = (clusterId: string) => {
    if (auth && !auth.clusterIds.includes(clusterId)) {
      throw new ApiError(
        403,
        "cluster_not_allowed",
        "cluster is outside the authenticated scope",
      );
    }
  };

  const scopedEnvelope = <T extends { cluster_id?: string }>(
    source: CollectionEnvelope<T>,
    clusterId: string,
  ): CollectionEnvelope<T> => {
    scope(clusterId);
    return {
      ...clone(source),
      items: source.items
        .filter((item) => !item.cluster_id || item.cluster_id === clusterId)
        .map(clone),
    };
  };

  const listViews = <T>(
    source: T[],
    clusterId: string,
    getCluster: (item: T) => string,
  ) => {
    scope(clusterId);
    return envelope(source.filter((item) => getCluster(item) === clusterId));
  };

  return {
    ...createKnowledgeMock(clone(phase1Knowledge.items), auth, wait),
    listClusters: async (signal) => {
      await wait(signal);
      return clone(
        auth
          ? clusters.filter((cluster) => auth.clusterIds.includes(cluster.id))
          : clusters,
      );
    },
    getCluster: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        clusters.find((cluster) => cluster.id === clusterId) ??
          unavailable("cluster"),
      );
    },
    getClusterCapabilities: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        demoCapabilities[clusterId] ?? unavailable("cluster capability"),
      );
    },
    getCapabilities: async (signal) => {
      await wait(signal);
      return clone(demoCatalog);
    },
    getPhase2Contract: async (signal) => {
      await wait(signal);
      return {
        schema_version: "rocketmq-sre.api.v1",
        effective_access: "read_only",
        cluster_mutation_supported: false,
        operations: [
          "read_alerts",
          "read_topology",
          "read_forecasts",
          "read_slo_health",
          "run_simulation",
          "read_readiness",
          "manage_postmortem_metadata",
          "manage_action_item_metadata",
        ],
      };
    },
    getEvidenceTasks: async (clusterId, _binding, signal) => {
      await wait(signal);
      scope(clusterId);
      return unavailable("persisted evidence collection tasks");
    },
    getCoverage: async (signal, clusterId, binding) => {
      await wait(signal);
      if (clusterId) scope(clusterId);
      const view = binding ? investigations.find((item) => item.investigation.id === binding.investigationId && item.investigation.cluster_id === clusterId && item.investigation.tenant_id === (auth?.tenantId ?? DEMO_TENANT_ID)) : undefined;
      const revision = binding ? view?.diagnosis_revisions.find((item) => item.id === binding.revisionId) : undefined;
      if (binding && (!clusterId || !view || !revision)) throw new ApiError(404, "diagnosis_revision_not_found", "diagnosis revision was not found in the authorized cluster");
      const boundEvidence = revision ? evidence.filter((item) => revision.evidence_ids.includes(item.evidence_id)) : evidence;
      return { ...clone(demoCoverage), quality: { ...demoCapabilityQuality(clusterId, auth?.tenantId ?? DEMO_TENANT_ID, boundEvidence), investigation_id: binding?.investigationId ?? null, revision_id: binding?.revisionId ?? null } };
    },
    getHealth: async (signal) => {
      await wait(signal);
      return { status: "healthy" };
    },
    getReadiness: async (signal) => {
      await wait(signal);
      return { status: "ready" };
    },
    getClusterSlo: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        demoClusterHealth[clusterId] ?? unavailable("cluster SLO"),
      );
    },
    getClusterHealth: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        demoClusterHealth[clusterId] ?? unavailable("cluster health"),
      );
    },
    getFleetHealth: async (region, signal) => {
      await wait(signal);
      return clone(demoFleetHealth(auth?.clusterIds, region));
    },
    getFleetHealthQuality: async (region, signal) => {
      await wait(signal);
      return clone(demoFleetHealthQuality(auth?.clusterIds, region));
    },
    getClusterForecasts: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      const cluster =
        clusters.find((item) => item.id === clusterId) ??
        unavailable("cluster");
      return clone(demoForecastReport(cluster.tenant_id, clusterId));
    },
    runSimulation: async (input, signal) => {
      await wait(signal);
      scope(input.cluster_id);
      return clone(
        demoSimulation(auth?.tenantId ?? DEMO_TENANT_ID, input),
      );
    },
    getUpgradeReadiness: async (
      clusterId,
      targetVersion,
      signal,
    ) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        demoUpgradeReadiness(
          auth?.tenantId ?? DEMO_TENANT_ID,
          clusterId,
          targetVersion,
        ),
      );
    },
    getDrReadiness: async (clusterId, targetRegion, signal) => {
      await wait(signal);
      scope(clusterId);
      return clone(
        demoDrReadiness(
          auth?.tenantId ?? DEMO_TENANT_ID,
          clusterId,
          targetRegion,
        ),
      );
    },
    onboardCluster: async (input, signal) => {
      await wait(signal);
      const existing = clusters.find(
        (cluster) =>
          cluster.external_cluster_key === input.external_cluster_key,
      );
      if (existing) {
        return { cluster: clone(existing), created: false };
      }
      const cluster = {
        id: crypto.randomUUID(),
        tenant_id: input.tenant_id,
        external_cluster_key: input.external_cluster_key,
        environment: input.environment,
        region: input.region,
        rocketmq_version: input.rocketmq_version,
        deployment_mode: input.deployment_mode,
        owner: input.owner,
        state: "pending" as const,
        effective_access_profile: "read_only" as const,
        created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
      };
      clusters.push(cluster);
      return { cluster: clone(cluster), created: true };
    },
    listAssets: async (clusterId, signal) => {
      await wait(signal);
      return scopedEnvelope(phase1Assets, clusterId);
    },
    getTopology: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return {
        ...clone(phase1Topology),
        assets: phase1Topology.assets.filter(
          (asset) => asset.cluster_id === clusterId,
        ),
        edges: phase1Topology.edges.filter(
          (edge) => edge.cluster_id === clusterId,
        ),
      };
    },
    listConversations: async (clusterId, signal) => {
      await wait(signal);
      return listViews(
        conversations,
        clusterId,
        (item) => item.conversation.cluster_id,
      );
    },
    getConversation: async (id, signal) => {
      await wait(signal);
      const result =
        conversations.find((item) => item.conversation.id === id) ??
        unavailable("conversation");
      scope(result.conversation.cluster_id);
      return clone(result);
    },
    createConversation: async (input, signal) => {
      await wait(signal);
      scope(input.cluster_id);
      const now = new Date().toISOString();
      const investigation: InvestigationView["investigation"] | undefined =
        input.persist_investigation
          ? {
              id: crypto.randomUUID(),
              tenant_id: auth?.tenantId ?? DEMO_TENANT_ID,
              cluster_id: input.cluster_id,
              title: input.question.slice(0, 120),
              resource: input.resource,
              symptom_family: "operator_question",
              fingerprint: `operator_question:${input.resource ?? "cluster"}`,
              status: "collecting",
              created_by: {
                subject: auth?.subject ?? "rocketmq-sre-development",
              },
              created_at: now,
              updated_at: now,
            }
          : undefined;
      const result: ConversationView = {
        conversation: {
          id: crypto.randomUUID(),
          tenant_id: auth?.tenantId ?? DEMO_TENANT_ID,
          cluster_id: input.cluster_id,
          question: input.question,
          resource: input.resource,
          status: "active",
          investigation_id: investigation?.id,
          created_by: {
            subject: auth?.subject ?? "rocketmq-sre-development",
          },
          created_at: now,
          updated_at: now,
        },
        investigation,
      };
      conversations.unshift(result);
      if (investigation) {
        investigations.unshift({
          investigation,
          timeline: [],
          diagnosis_revisions: [],
        });
      }
      return clone(result);
    },
    getAnswerPreview: async () => {
      throw new ApiError(503, "saved_answer_required", "Answer previews require persisted evidence.");
    },
    createInvestigation: async () => {
      throw new ApiError(503, "investigation_service_required", "Creating an investigation requires a control plane.");
    },
    listConversationTurns: async (id, signal) => {
      await wait(signal);
      const conversation =
        conversations.find((item) => item.conversation.id === id) ??
        unavailable("conversation");
      scope(conversation.conversation.cluster_id);
      return {
        schema_version: "rocketmq-sre.conversation-turn-page.v1",
        items: clone(conversationTurns.get(id) ?? []),
        observed_at: new Date().toISOString(),
      } satisfies ConversationTurnPage;
    },
    async submitConversationTurn(id, input, signal) {
      await wait(signal);
      const conversation =
        conversations.find((item) => item.conversation.id === id) ??
        unavailable("conversation");
      scope(conversation.conversation.cluster_id);
      const now = new Date().toISOString();
      const evidenceId = crypto.randomUUID();
      const resource =
        input.resource ?? conversation.conversation.resource ?? "cluster/overview";
      const source = resource.startsWith("metrics/")
        ? "prometheus"
        : "rocketmq-mcp";
      const queryResource =
        source === "prometheus" ? resource.slice("metrics/".length) : resource;
      const turnId = crypto.randomUUID();
      const answerId = crypto.randomUUID();
      const correlationId = crypto.randomUUID();
      const modelInvocationId = crypto.randomUUID();
      const diagnosticPack = mockDiagnosticPack(resource);
      const investigationView = conversation.conversation.investigation_id
        ? investigations.find(
            (item) =>
              item.investigation.id ===
              conversation.conversation.investigation_id,
          )
        : undefined;
      const diagnosisRevision: InvestigationDiagnosisRevision | null =
        investigationView
          ? {
              id: crypto.randomUUID(),
              investigation_id: investigationView.investigation.id,
              conversation_id: id,
              turn_id: turnId,
              answer_revision_id: answerId,
              revision: investigationView.diagnosis_revisions.length + 1,
              pack_id: diagnosticPack,
              pack_version:
                diagnosticPack === "consumer-lag.v2" ? "2.0.0" : "1.0.0",
              status: "inconclusive",
              rule_result: {
                status: "inconclusive",
                missing_required_evidence: [],
              },
              hypotheses: [],
              evidence_ids: [evidenceId],
              primary_model_invocation_id: modelInvocationId,
              execution_eligible: false,
              partial: false,
              correlation_id: correlationId,
              created_at: now,
            }
          : null;
      const result: ConversationTurnView = {
        turn: {
          id: turnId,
          conversation_id: id,
          tenant_id: conversation.conversation.tenant_id,
          cluster_id: conversation.conversation.cluster_id,
          sequence: (conversationTurns.get(id)?.length ?? 0) + 1,
          question: input.question,
          resource,
          status: "answered",
          query_intent: {
            schema_version: "rocketmq-sre.conversation-query-intent.v1",
            kind:
              source === "prometheus"
                ? resource.startsWith("metrics/instant/")
                  ? "metric_instant"
                  : "metric_range"
                : "cluster_overview",
            source,
            resource: queryResource,
            window_seconds: input.window_seconds ?? 900,
          },
          correlation_id: correlationId,
          created_at: now,
          completed_at: now,
        },
        answer: {
          id: answerId,
          conversation_id: id,
          turn_id: turnId,
          revision: 1,
          answer:
            "只读数据源已返回可用证据。当前结果用于辅助诊断；模型没有执行任何集群变更。",
          mode: "model_assisted",
          citations: [
            {
              evidence_id: evidenceId,
              source,
              resource: queryResource,
              content_hash: `sha256:${"a".repeat(64)}`,
              observed_at: now,
              freshness_seconds: 2,
              partial: false,
            },
          ],
          evidence_ids: [evidenceId],
          model_invocation_id: modelInvocationId,
          partial: false,
          warnings: [],
          created_at: now,
        },
        diagnosis_revision: diagnosisRevision,
      };
      const turns = conversationTurns.get(id) ?? [];
      turns.push(result);
      conversationTurns.set(id, turns);
      evidence.push({
        ...clone(phase1Evidence.items[0]),
        evidence_id: evidenceId,
        tenant_id: conversation.conversation.tenant_id,
        cluster_id: conversation.conversation.cluster_id,
        source,
        resource: queryResource,
        observed_at: now,
        time_range: { start: new Date(Date.parse(now) - (input.window_seconds ?? 900) * 1000).toISOString(), end: now },
        freshness_seconds: 2,
        partial: false,
        coverage: "available",
        content_hash: result.answer!.citations[0].content_hash,
        correlation_id: correlationId,
        query_id: turnId,
        warnings: [],
        content: { storage: "inline", value: { demo: true, source, resource: queryResource, status: "available" } },
      });
      conversation.conversation.updated_at = now;
      if (investigationView && diagnosisRevision) {
        investigationView.investigation.updated_at = now;
        investigationView.diagnosis_revisions.push(diagnosisRevision);
        investigationView.timeline.push({
          id: crypto.randomUUID(),
          tenant_id: investigationView.investigation.tenant_id,
          cluster_id: investigationView.investigation.cluster_id,
          investigation_id: investigationView.investigation.id,
          event_type: "conversation_diagnosis_revision_created",
          summary: "Conversation evidence evaluated by a diagnostic pack",
          details: {
            answer_revision_id: answerId,
            diagnosis_revision_id: diagnosisRevision.id,
            execution_eligible: false,
          },
          correlation_id: correlationId,
          actor: { subject: auth?.subject ?? "rocketmq-sre-development" },
          occurred_at: now,
        });
      }
      return clone(result);
    },
    async streamConversationTurn(id, input, onEvent, signal) {
      const result = await this.submitConversationTurn(id, input, signal);
      const resetsUnsafePreview = input.question.includes(
        SECURITY_QUALIFICATION_MARKER,
      );
      const base = {
        schema_version: "rocketmq-sre.conversation-stream-event.v1" as const,
        conversation_id: id,
        turn_id: result.turn.id,
        correlation_id: result.turn.correlation_id,
        provisional: false,
        evidence_ids: result.answer?.evidence_ids ?? [],
      };
      onEvent({ ...base, sequence: 1, event_type: "accepted" });
      if (result.answer) {
        onEvent({ ...base, sequence: 2, event_type: "evidence_ready" });
        onEvent({
          ...base,
          sequence: 3,
          event_type: "diagnosis_ready",
          diagnostic_pack: result.diagnosis_revision?.pack_id,
        });
        onEvent({
          ...base,
          sequence: 4,
          event_type: "answer_delta",
          provisional: true,
          delta: resetsUnsafePreview
            ? SECURITY_QUALIFICATION_PREVIEW
            : result.answer.answer,
        });
        await wait(signal);
        if (resetsUnsafePreview) {
          onEvent({
            ...base,
            sequence: 5,
            event_type: "preview_reset",
          });
          await wait(signal);
        }
        onEvent({
          ...base,
          sequence: resetsUnsafePreview ? 6 : 5,
          event_type: "completed",
          final_turn: result,
        });
      } else {
        onEvent({
          ...base,
          sequence: 2,
          event_type: result.turn.status === "cancelled" ? "cancelled" : "completed",
          final_turn: result,
        });
      }
      return result;
    },
    cancelConversationQuery: async (id, signal) => {
      await wait(signal);
      const conversation =
        conversations.find((item) => item.conversation.id === id) ??
        unavailable("conversation");
      scope(conversation.conversation.cluster_id);
      return {
        schema_version: "rocketmq-sre.conversation-cancel.v1",
        cancellation_requested: false,
        observed_at: new Date().toISOString(),
      } satisfies ConversationCancelResult;
    },
    listInvestigations: async (clusterId, signal) => {
      await wait(signal);
      return listViews(
        investigations,
        clusterId,
        (item) => item.investigation.cluster_id,
      );
    },
    // Demo records remain manual; they cannot grant real run controls or receipts.
    listInvestigationRuns: manualRunServiceUnavailable,
    getInvestigationRun: manualRunServiceUnavailable,
    getInvestigationRunControls: manualRunServiceUnavailable,
    createInvestigationRun: manualRunServiceUnavailable,
    commandInvestigationRun: manualRunServiceUnavailable,
    getInvestigationRunEvents: manualRunServiceUnavailable,
    getInvestigationRunRevision: manualRunServiceUnavailable,
    getInvestigation: async (id, signal) => {
      await wait(signal);
      const result =
        investigations.find((item) => item.investigation.id === id) ??
        unavailable("investigation");
      scope(result.investigation.cluster_id);
      return clone(result);
    },
    promoteInvestigation: async (id, input, signal) => {
      await wait(signal);
      const result =
        investigations.find((item) => item.investigation.id === id) ??
        unavailable("investigation");
      scope(result.investigation.cluster_id);
      if (result.investigation.incident_id) {
        throw new ApiError(
          409,
          "workflow_conflict",
          "investigation is already promoted",
        );
      }
      const now = new Date().toISOString();
      const incidentId = crypto.randomUUID();
      result.investigation.incident_id = incidentId;
      result.investigation.status = "promoted";
      result.investigation.updated_at = now;
      const incident: IncidentView = {
        incident: {
          id: incidentId,
          tenant_id: result.investigation.tenant_id,
          cluster_id: result.investigation.cluster_id,
          title: input.title?.trim() || result.investigation.title,
          status: "new",
          summary: input.reason,
          severity: "warning",
          owner: "unassigned",
          occurrence_count: 0,
          created_at: now,
          updated_at: now,
        },
        investigation: clone(result.investigation),
        timeline: [],
        diagnosis_revisions: [],
      };
      incidents.unshift(incident);
      return clone(incident);
    },
    listIncidents: async (clusterId, signal) => {
      await wait(signal);
      return listViews(
        incidents,
        clusterId,
        (item) => item.incident.cluster_id,
      );
    },
    getIncident: async (id, signal) => {
      await wait(signal);
      const result =
        incidents.find((item) => item.incident.id === id) ??
        unavailable("incident");
      scope(result.incident.cluster_id);
      return clone(result);
    },
    getNameserverRouteHistory: async (id, query, signal) => {
      await wait(signal);
      scope(query.cluster_id);
      const incident = incidents.find((item) => item.incident.id === id)?.incident;
      if (!incident || incident.cluster_id !== query.cluster_id || (auth && incident.tenant_id !== auth.tenantId) ||
          ![`topic/${query.topic}`, `namesrv-route/${query.topic}`].includes(incident.resource ?? "")) {
        return unavailable("incident");
      }
      throw new ApiError(503, "route_history_unavailable", "Route history requires a control plane.");
    },
    getIncidentTopology: async (id, signal) => {
      await wait(signal);
      const result =
        incidents.find((item) => item.incident.id === id) ??
        unavailable("incident");
      scope(result.incident.cluster_id);
      const resource =
        result.incident.resource ?? `cluster:${result.incident.cluster_id}`;
      return clone<IncidentTopologyView>({
        schema_version: "rocketmq-sre.incident-topology.v1",
        incident_id: id,
        nodes: [
          {
            key: resource,
            kind: resource.split(":")[0] || "resource",
            display_name: resource,
            alert_count: Math.max(result.incident.occurrence_count, 1),
          },
          {
            key: `cluster:${result.incident.cluster_id}`,
            kind: "cluster",
            display_name: "RocketMQ cluster",
            alert_count: 0,
          },
        ],
        edges: [
          {
            from: resource,
            to: `cluster:${result.incident.cluster_id}`,
            relation: "member_of",
          },
        ],
        partial: result.diagnosis_revisions.some(
          (revision) => revision.partial,
        ),
        warnings: [],
      });
    },
    getIncidentOperations: async (id, signal) => {
      await wait(signal);
      const state =
        incidentOperations[id] ?? unavailable("incident operations");
      scope(state.cluster_id);
      return clone(state);
    },
    applyIncidentOperation: async (
      id,
      input: IncidentOperationRequest,
      signal,
    ) => {
      await wait(signal);
      const state =
        incidentOperations[id] ?? unavailable("incident operations");
      const incident =
        incidents.find((item) => item.incident.id === id) ??
        unavailable("incident");
      scope(state.cluster_id);
      const now = new Date().toISOString();
      let relatedIncidentId: string | undefined;
      switch (input.action) {
        case "acknowledge":
          state.acknowledged_by ??= auth?.subject ?? "demo-operator";
          state.sla.acknowledged_at ??= now;
          state.sla.acknowledgement_breached = false;
          break;
        case "assign":
          state.owner = input.owner;
          incident.incident.owner = input.owner;
          break;
        case "suppress":
          state.suppressed_until = input.until;
          state.suppression_reason = input.reason;
          break;
        case "merge":
          state.merged_into_incident_id = input.target_incident_id;
          relatedIncidentId = input.target_incident_id;
          break;
        case "split":
          relatedIncidentId = crypto.randomUUID();
          state.split_incident_ids.push(relatedIncidentId);
          break;
        case "reopen":
          relatedIncidentId = crypto.randomUUID();
          break;
      }
      state.updated_at = now;
      const timeline = {
        id: crypto.randomUUID(),
        tenant_id: state.tenant_id,
        cluster_id: state.cluster_id,
        incident_id: id,
        event_type: `incident_${input.action}`,
        summary: `Incident ${input.action}`,
        details: {
          related_incident_id: relatedIncidentId,
          cluster_mutation_performed: false,
        },
        correlation_id: crypto.randomUUID(),
        actor: {
          subject: auth?.subject ?? "demo-operator",
        },
        occurred_at: now,
      };
      incident.timeline.push(timeline);
      return clone<IncidentOperationResult>({
        schema_version: "rocketmq-sre.incident-operation-result.v1",
        state,
        related_incident_id: relatedIncidentId,
        timeline_event: timeline,
        cluster_mutation_performed: false,
      });
    },
    getGithubWorkflowContext: async (kind, id, cluster, signal) => {
      await wait(signal);
      scope(cluster);
      const obj = kind === "incident" ? incidents.find(v => v.incident.id === id)?.incident :
        investigations.find(v => v.investigation.id === id)?.investigation;
      if (!obj || obj.cluster_id !== cluster) return unavailable(kind);
      return {tenant_id: obj.tenant_id, cluster_id: cluster, object_id:id, object_kind:kind, resource:obj.resource ?? null,
        window_start: new Date(Date.parse(obj.created_at) - 86400000).toISOString(), window_end:obj.updated_at, items:[], partial:false, deployments:[], deployments_partial:false};
    },
    getIncidentHandoffs: async (id, _before, signal) => {
      await wait(signal);
      const view = incidents.find((item) => item.incident.id === id) ?? unavailable("incident");
      scope(view.incident.cluster_id);
      return { tenant_id: view.incident.tenant_id, cluster_id: view.incident.cluster_id,
        incident_id: id, current_basis: null, versions: [], notification_targets: [], targets_truncated: false, next_before: null };
    },
    applyIncidentHandoff: async () => {
      throw new ApiError(503, "handoff_service_required", "Recording a shift handoff requires a control plane.");
    },
    getShiftHandoff: async (clusterId, signal) => {
      await wait(signal);
      if (clusterId) {
        scope(clusterId);
      }
      const summary = clone(demoShiftHandoff);
      if (clusterId && clusterId !== summary.unresolved_incidents[0]?.cluster_id) {
        for (const key of [
          "new_incidents",
          "unresolved_incidents",
          "risk_trends",
          "recent_changes",
          "expiring_certificates",
          "capacity_risks",
          "overdue_action_items",
          "source_gaps",
        ] as const) {
          summary[key] = [];
        }
        summary.incident_activity = { ended_incidents: [], awaiting_acknowledgement: [], truncated_groups: [] };
      }
      return summary;
    },
    getOperationsReport: async (window, clusterId, signal) => {
      await wait(signal);
      if (clusterId) {
        scope(clusterId);
      }
      const report = clone(demoOperationsReport);
      report.window = window;
      const end = new Date(report.window_end);
      report.window_start = new Date(
        end.getTime() -
          (window === "weekly" ? 7 : 1) * 24 * 60 * 60 * 1_000,
      ).toISOString();
      if (clusterId && clusterId !== report.worst_clusters[0]?.cluster_id) {
        report.worst_clusters = [];
        report.slo_burns = [];
        report.diagnostic_pack_findings = [];
        report.repeat_incidents = [];
        report.forecast_errors = [];
        report.source_gaps = [];
        report.forecast_mean_absolute_error = null;
      }
      return report;
    },
    downloadOperationsReport: async (
      window,
      format,
      clusterId,
      signal,
    ) => {
      await wait(signal);
      if (clusterId) {
        scope(clusterId);
      }
      const report = {
        ...clone(demoOperationsReport),
        window,
      };
      const content =
        format === "html"
          ? `<h1>RocketMQ AI SRE ${window} report</h1><p>RocketMQ mutations: 0</p>`
          : `# RocketMQ AI SRE ${window} report\n\n- RocketMQ mutations: 0\n`;
      return new Blob([content, JSON.stringify(report)], {
        type:
          format === "html"
            ? "text/html; charset=utf-8"
            : "text/markdown; charset=utf-8",
      });
    },
    createPostmortem: async (incidentId, _input, signal) => {
      await wait(signal);
      const existing = postmortems.find(
        (item) => item.postmortem.incident_id === incidentId,
      );
      if (existing) {
        return clone(existing);
      }
      const incident =
        incidents.find((item) => item.incident.id === incidentId) ??
        unavailable("incident");
      scope(incident.incident.cluster_id);
      const now = new Date().toISOString();
      const postmortemId = crypto.randomUUID();
      const evidenceIds =
        incident.diagnosis_revisions.at(-1)?.evidence_ids ?? [];
      const rootCause = {
        code: "consumer_lag_growth",
        statement:
          "消费速率低于到达速率，导致队列堆积持续增长。",
        evidence_ids: evidenceIds.slice(0, 2),
      };
      const action: ActionItem = {
        id: crypto.randomUUID(),
        tenant_id: incident.incident.tenant_id,
        cluster_id: incident.incident.cluster_id,
        postmortem_id: postmortemId,
        incident_id: incidentId,
        title: "验证消费者扩容后的净消费速率",
        owner: null,
        due_at: null,
        status: "open",
        verification: null,
        evidence_ids: evidenceIds.slice(0, 1),
        execution_journal: null,
        created_at: now,
        updated_at: now,
        completed_at: null,
      };
      const result: PostmortemView = {
        postmortem: {
          id: postmortemId,
          tenant_id: incident.incident.tenant_id,
          cluster_id: incident.incident.cluster_id,
          incident_id: incidentId,
          status: "draft",
          current_revision: 1,
          confirmed_by: null,
          confirmed_at: null,
          published_knowledge_item_id: null,
          created_by:
            auth?.subject ?? "rocketmq-sre-development",
          created_at: now,
          updated_at: now,
        },
        revisions: [
          {
            id: crypto.randomUUID(),
            postmortem_id: postmortemId,
            revision: 1,
            summary: `${incident.incident.title}；AI 已生成证据化复盘草稿。`,
            impact: `影响资源：${incident.incident.resource ?? "cluster"}；严重度：${incident.incident.severity ?? "未分类"}。`,
            detection: `由 ${incident.incident.symptom_family ?? "operator_query"} 检测。`,
            timeline: clone(incident.timeline),
            root_causes: evidenceIds.length > 0 ? [rootCause] : [],
            contributing_factors: [],
            conclusions:
              evidenceIds.length > 0
                ? [
                    {
                      code: "incident_scope_confirmed",
                      statement: "影响范围已由只读 Evidence 确认。",
                      evidence_ids: evidenceIds.slice(0, 2),
                    },
                  ]
                : [],
            recovery: "恢复步骤尚待操作员确认。",
            effective_actions: [],
            ineffective_actions: [],
            evidence_ids: evidenceIds,
            model_invocation_id: crypto.randomUUID(),
            edited_by:
              auth?.subject ?? "rocketmq-sre-development",
            human_confirmed: false,
            created_at: now,
          },
        ],
        action_items: [action],
        recurrences: [],
        todos: [],
        knowledge_item: null,
        execution_journal_empty: true,
      };
      postmortems.push(result);
      actionItems.push(action);
      return clone(result);
    },
    getPostmortem: async (id, signal) => {
      await wait(signal);
      const result =
        postmortems.find((item) => item.postmortem.id === id) ??
        unavailable("postmortem");
      scope(result.postmortem.cluster_id);
      return clone(result);
    },
    patchPostmortem: async (
      id,
      input: PostmortemPatchRequest,
      signal,
    ) => {
      await wait(signal);
      const result =
        postmortems.find((item) => item.postmortem.id === id) ??
        unavailable("postmortem");
      scope(result.postmortem.cluster_id);
      const current = result.revisions.at(-1);
      if (!current) {
        return unavailable("postmortem revision");
      }
      const now = new Date().toISOString();
      result.revisions.push({
        ...clone(current),
        ...clone(input),
        id: crypto.randomUUID(),
        revision: current.revision + 1,
        postmortem_id: id,
        edited_by: auth?.subject ?? "rocketmq-sre-development",
        human_confirmed: input.human_confirmed,
        created_at: now,
      });
      result.postmortem.current_revision += 1;
      result.postmortem.status = input.human_confirmed
        ? "confirmed"
        : "in_review";
      result.postmortem.updated_at = now;
      result.postmortem.confirmed_by = input.human_confirmed
        ? auth?.subject ?? "rocketmq-sre-development"
        : result.postmortem.confirmed_by;
      result.postmortem.confirmed_at = input.human_confirmed
        ? now
        : result.postmortem.confirmed_at;
      return clone(result);
    },
    publishPostmortem: async (
      id,
      input: PostmortemPublishRequest,
      signal,
    ) => {
      await wait(signal);
      const result =
        postmortems.find((item) => item.postmortem.id === id) ??
        unavailable("postmortem");
      scope(result.postmortem.cluster_id);
      if (
        !input.human_confirmed ||
        result.postmortem.status !== "confirmed"
      ) {
        throw new ApiError(
          400,
          "human_validation_required",
          "当前 Revision 需要人工确认后才能发布。",
        );
      }
      const now = new Date().toISOString();
      const knowledgeId = crypto.randomUUID();
      result.postmortem.status = "published";
      result.postmortem.published_knowledge_item_id = knowledgeId;
      result.postmortem.updated_at = now;
      result.knowledge_item = {
        id: knowledgeId,
        tenant_id: result.postmortem.tenant_id,
        cluster_id: result.postmortem.cluster_id,
        title: `Postmortem: ${result.revisions.at(-1)?.summary ?? id}`,
        component: input.component,
        rocketmq_version_range: input.rocketmq_version_range,
        source_uri: `rocketmq-sre://postmortems/${id}`,
        source_version: `revision-${result.postmortem.current_revision}`,
        valid_from: now,
        valid_until: null,
        owner: input.owner,
        review_status: "validated",
        review_due_at: input.review_due_at,
        sensitivity: "internal",
        content_hash: `sha256:${"0".repeat(64)}`,
        conflict: false,
        created_at: now,
        updated_at: now,
      };
      return clone(result);
    },
    listActionItems: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return {
        items: clone(
          actionItems.filter((item) => item.cluster_id === clusterId),
        ),
        partial: false,
        observed_at: new Date().toISOString(),
      };
    },
    patchActionItem: async (
      id,
      input: ActionItemPatchRequest,
      signal,
    ) => {
      await wait(signal);
      const item =
        actionItems.find((candidate) => candidate.id === id) ??
        unavailable("action item");
      scope(item.cluster_id);
      item.status = input.status;
      item.owner = input.owner ?? item.owner;
      item.due_at = input.due_at ?? item.due_at;
      item.verification = input.verification ?? null;
      item.evidence_ids = input.evidence_ids ?? [];
      item.updated_at = new Date().toISOString();
      item.completed_at =
        input.status === "completed" ? item.updated_at : null;
      for (const postmortem of postmortems) {
        const index = postmortem.action_items.findIndex(
          (candidate) => candidate.id === id,
        );
        if (index >= 0) {
          postmortem.action_items[index] = clone(item);
        }
      }
      return clone(item);
    },
    diagnoseIncident: async (id, signal) => {
      await wait(signal);
      if (auth && !auth.roles.some((role) =>
        ["diagnose", "operator", "sre-admin", "rocketmq:diagnose", "rocketmq:sre"].includes(role),
      )) {
        throw new ApiError(403, "unauthorized_scope", "Diagnosis permission required");
      }
      const result =
        incidents.find(({ incident }) =>
          incident.id === id && (!auth || incident.tenant_id === auth.tenantId),
        ) ??
        unavailable("incident");
      const { incident, diagnosis_revisions: revisions } = result;
      scope(incident.cluster_id);
      if (incident.status === "resolved" || incident.status === "escalated") {
        throw new ApiError(409, "conflict", "Terminal incident");
      }

      // No fresh observations are collected by the demo. Persist a partial
      // revision so a subsequent scoped GET can recover the same result.
      const pack = incident.symptom_family === "controller_heartbeat"
        ? "controller-ha.v1"
        : mockDiagnosticPack(incident.resource ?? incident.title);
      const revision = {
        id: crypto.randomUUID(),
        incident_id: id,
        revision: revisions.reduce((max, item) => Math.max(max, item.revision), 0) + 1,
        status: "needs_evidence" as const,
        rule_result: { pack_id: pack, status: "inconclusive", findings: [] },
        hypotheses: [],
        evidence_ids: [],
        execution_eligible: false as const,
        partial: true,
        created_at: new Date().toISOString(),
      };
      revisions.push(revision);
      incident.status = revision.status;
      incident.updated_at = revision.created_at;
      return {
        schema_version: "rocketmq-sre.diagnosis.v1",
        incident_id: id,
        revision: { ...clone(revision), primary_model_invocation_id: null },
        pack_id: pack,
        mode: "rules_only",
        reason: "RulesOnlyDiagnosisNotExecutable",
        budget: {
          tool_calls_used: 0, tool_calls_limit: 12,
          query_retries_used: 0, query_retries_limit: 2,
          schema_repairs_used: 0, schema_repairs_limit: 1,
          model_input_tokens: 0, model_output_tokens: 0,
        },
        execution_eligible: false,
      };
    },
    listInspections: async (clusterId, signal) => {
      await wait(signal);
      return listViews(
        inspections,
        clusterId,
        (item) => item.run.cluster_id,
      );
    },
    getInspection: async (id, signal) => {
      await wait(signal);
      const result =
        inspections.find((item) => item.run.id === id) ??
        unavailable("inspection");
      scope(result.run.cluster_id);
      return clone(result);
    },
    createInspection: async (input, signal) => {
      await wait(signal);
      scope(input.cluster_id);
      const now = new Date().toISOString();
      const result: InspectionView = {
        run: {
          id: crypto.randomUUID(),
          tenant_id: auth?.tenantId ?? DEMO_TENANT_ID,
          cluster_id: input.cluster_id,
          template: input.template,
          status: input.schedule ? "scheduled" : "running",
          schedule: input.schedule,
          finding_count: 0,
          partial: false,
          started_at: input.schedule ? undefined : now,
          created_at: now,
        },
        recommendations: [],
      };
      inspections.unshift(result);
      return clone(result);
    },
    runInspection: async (id, signal) => {
      await wait(signal);
      const result =
        inspections.find((item) => item.run.id === id) ??
        unavailable("inspection");
      scope(result.run.cluster_id);
      const now = new Date().toISOString();
      result.run.status = "completed";
      result.run.started_at ??= now;
      result.run.completed_at = now;
      result.run.finding_count = Math.max(result.run.finding_count, 1);
      if (result.recommendations.length === 0) {
        const recommendation: Recommendation = {
          id: crypto.randomUUID(),
          inspection_run_id: result.run.id,
          tenant_id: result.run.tenant_id,
          cluster_id: result.run.cluster_id,
          severity: "warning",
          title: `${result.run.template} 检查发现需人工确认的证据`,
          rationale: "建议复核 partial 证据并保留当前只读边界。",
          evidence_ids: [],
          status: "open",
          created_at: now,
          updated_at: now,
        };
        result.recommendations.push(recommendation);
        recommendations.unshift(clone(recommendation));
      }
      return clone(result);
    },
    getInspectionReport: async (id, format, signal) => {
      await wait(signal);
      const result =
        inspections.find((item) => item.run.id === id) ??
        unavailable("inspection");
      scope(result.run.cluster_id);
      const markdown = [
        `# Inspection ${result.run.id}`,
        "",
        `- Template: ${result.run.template}`,
        `- Status: ${result.run.status}`,
        `- Partial: ${String(result.run.partial)}`,
        `- Findings: ${result.run.finding_count}`,
      ].join("\n");
      return format === "html"
        ? {
            schema_version: "rocketmq-sre.inspection-report.v1",
            media_type: "text/html; charset=utf-8",
            file_name: `inspection-${id}.html`,
            content: `<h1>Inspection ${id}</h1><p>Status: ${result.run.status}</p>`,
          }
        : {
            schema_version: "rocketmq-sre.inspection-report.v1",
            media_type: "text/markdown; charset=utf-8",
            file_name: `inspection-${id}.md`,
            content: markdown,
          };
    },
    listRecommendations: async (clusterId, signal) => {
      await wait(signal);
      return scopedEnvelope(
        { ...phase1Recommendations, items: recommendations },
        clusterId,
      );
    },
    dispositionRecommendation: async (id, input, signal) => {
      await wait(signal);
      const recommendation =
        recommendations.find((item) => item.id === id) ??
        inspections
          .flatMap((item) => item.recommendations)
          .find((item) => item.id === id) ??
        unavailable("recommendation");
      scope(recommendation.cluster_id);
      if (
        ["dismissed", "resolved", "promoted"].includes(
          recommendation.status,
        )
      ) {
        throw new ApiError(
          409,
          "workflow_conflict",
          "terminal recommendation cannot be changed",
        );
      }
      if (input.status === "assigned" && !input.assignee?.trim()) {
        throw new ApiError(
          400,
          "invalid_recommendation",
          "assigned recommendations require an assignee",
        );
      }
      const updated = {
        ...recommendation,
        status: input.status,
        assignee: input.assignee?.trim() || undefined,
        investigation_id:
          input.status === "promoted"
            ? (recommendation.investigation_id ?? crypto.randomUUID())
            : recommendation.investigation_id,
        incident_id:
          input.status === "promoted" && input.promote_to === "incident"
            ? (recommendation.incident_id ?? crypto.randomUUID())
            : recommendation.incident_id,
        updated_at: new Date().toISOString(),
      };
      for (const source of [
        recommendations,
        ...inspections.map((item) => item.recommendations),
      ]) {
        const index = source.findIndex((item) => item.id === id);
        if (index >= 0) {
          source[index] = clone(updated);
        }
      }
      return clone(updated);
    },
    listEvidence: async (clusterId, signal) => {
      await wait(signal);
      return scopedEnvelope({ ...phase1Evidence, items: evidence }, clusterId);
    },
    getEvidence: async (id, signal) => {
      await wait(signal);
      const result =
        evidence.find((item) => item.evidence_id === id) ??
        unavailable("evidence");
      scope(result.cluster_id);
      return clone(result);
    },
    getEvidenceContent: async (id, signal) => {
      await wait(signal);
      const result =
        evidence.find((item) => item.evidence_id === id) ??
        unavailable("evidence");
      scope(result.cluster_id);
      return result.content.storage === "inline"
        ? clone(result.content.value)
        : {
            visible_connections: 3,
            truncated: true,
          };
    },
    getMessageJourney: async (clusterId, traceOrMessageId, signal) => {
      await wait(signal);
      scope(clusterId);
      if (!traceOrMessageId.trim()) {
        throw new ApiError(
          400,
          "invalid_request",
          "message or trace identifier is required",
        );
      }
      return {
        ...clone(phase1MessageJourney),
        cluster_id: clusterId,
      };
    },
    listKnowledge: async (clusterId, signal) => {
      await wait(signal);
      scope(clusterId);
      return {
        ...clone(phase1Knowledge),
        items: phase1Knowledge.items.filter(
          (item) => !item.cluster_id || item.cluster_id === clusterId,
        ),
      };
    },
    getModelCapabilities: async (signal) => {
      await wait(signal);
      return clone(phase4ModelCapabilities);
    },
    listModelProfileLifecycles: async (signal) => {
      await wait(signal);
      return modelLifecycle.list();
    },
    transitionModelProfileLifecycle: async (id, input, signal) => {
      await wait(signal);
      return modelLifecycle.transition(
        id,
        input,
        auth?.subject ?? "demo-model-governance",
      );
    },
    rollbackModelProfile: async (id, input, signal) => {
      await wait(signal);
      return modelLifecycle.rollback(
        id,
        input,
        auth?.subject ?? "demo-model-governance",
      );
    },
    runModelProfileSmoke: async (id, signal) => {
      await wait(signal);
      return modelLifecycle.smoke(id);
    },
    listAutonomyOutcomes: async (query, signal) => {
      await wait(signal);
      if (query.clusterId) {
        scope(query.clusterId);
      }
      const allowedClusterIds = query.clusterId
        ? [query.clusterId]
        : (auth?.clusterIds ?? clusters.map((cluster) => cluster.id));
      const matching = phase4AutonomyOutcomes.items.filter(
        (item) =>
          allowedClusterIds.includes(item.cluster_id) &&
          (!query.action || item.action === query.action) &&
          (!query.class || item.class === query.class) &&
          (!query.from || item.occurred_at >= query.from) &&
          (!query.until || item.occurred_at < query.until),
      );
      const limit = Math.max(1, Math.min(query.limit ?? 100, 200));
      return {
        ...clone(phase4AutonomyOutcomes),
        items: clone(matching.slice(0, limit)),
        truncated: matching.length > limit,
      };
    },
    listAutonomyScopes: async (clusterId, limit = 100, signal) => {
      await wait(signal);
      scope(clusterId);
      const matching = autonomyScopes.filter(
        (item) => item.policy.cluster_id === clusterId,
      );
      const boundedLimit = Math.max(1, Math.min(limit, 200));
      return {
        schema_version: "rocketmq-sre.autonomy.v1",
        items: clone(matching.slice(0, boundedLimit)),
        truncated: matching.length > boundedLimit,
      };
    },
    transitionAutonomyScope: async (scopeKey, input, signal) => {
      await wait(signal);
      scope(scopeKey.clusterId);
      requireOperator(auth);
      const autonomyScope = autonomyScopes.find(
        (item) =>
          item.policy.cluster_id === scopeKey.clusterId &&
          item.policy.action === scopeKey.action &&
          item.policy.action_version === scopeKey.actionVersion,
      );
      if (!autonomyScope) {
        throw unavailable("autonomy scope");
      }
      validateAutonomyTransition(autonomyScope, input);
      const previousMode = autonomyScope.lifecycle.mode;
      autonomyScope.lifecycle = {
        ...autonomyScope.lifecycle,
        mode: input.target_mode,
        previous_mode:
          input.target_mode === "paused" ? previousMode : null,
        pause_reason:
          input.target_mode === "paused"
            ? input.reason?.trim() ?? null
            : null,
        lifecycle_revision:
          autonomyScope.lifecycle.lifecycle_revision + 1,
        updated_by: auth?.subject ?? "demo-operator",
        updated_at: new Date().toISOString(),
      };
      autonomyScope.reason_codes = [
        input.target_mode === "autonomous"
          ? "owner_confirmed_autonomous"
          : `operator_enabled_${input.target_mode}`,
      ];
      return clone(autonomyScope);
    },
    setAutonomyFreeze: async (input, signal) => {
      await wait(signal);
      if (input.cluster_id) {
        scope(input.cluster_id);
      }
      requireOperator(auth);
      validateBoundedReason(input.reason);
      const autonomyScope = autonomyScopes.find(
        (item) =>
          item.policy.cluster_id === input.cluster_id &&
          item.policy.action === input.action &&
          item.policy.action_version === input.action_version,
      );
      if (!autonomyScope) {
        throw unavailable("autonomy scope");
      }
      const current = autonomyScope.active_freezes[0];
      const view = {
        id:
          current?.id ??
          "7c000000-0000-4000-8000-000000000099",
        cluster_id: input.cluster_id ?? null,
        action: input.action ?? null,
        action_version: input.action_version ?? null,
        revision: (current?.revision ?? 0) + 1,
        active: input.active,
        reason: input.reason.trim(),
        starts_at: input.starts_at,
        expires_at: input.expires_at ?? null,
        updated_by: auth?.subject ?? "demo-operator",
        updated_at: new Date().toISOString(),
      };
      autonomyScope.active_freezes = input.active ? [view] : [];
      return clone(view);
    },
    setAutonomyKillSwitch: async (input, signal) => {
      await wait(signal);
      scope(input.cluster_id);
      requireOperator(auth);
      validateBoundedReason(input.reason);
      const autonomyScope = autonomyScopes.find(
        (item) =>
          item.policy.cluster_id === input.cluster_id &&
          item.policy.action === input.action &&
          item.policy.action_version === input.action_version,
      );
      if (!autonomyScope) {
        throw unavailable("autonomy scope");
      }
      const view = {
        cluster_id: input.cluster_id,
        action: input.action,
        action_version: input.action_version,
        revision: (autonomyScope.kill_switch?.revision ?? 0) + 1,
        active: input.active,
        reason: input.reason.trim(),
        updated_by: auth?.subject ?? "demo-operator",
        updated_at: new Date().toISOString(),
      };
      autonomyScope.kill_switch = view;
      return clone(view);
    },
    getAutonomyOperationalReport: async (query, signal) => {
      await wait(signal);
      if (query.clusterId) {
        scope(query.clusterId);
      }
      const visibleClusterIds = query.clusterId
        ? [query.clusterId]
        : (auth?.clusterIds ?? clusters.map((cluster) => cluster.id));
      const tenantId = auth?.tenantId ?? DEMO_TENANT_ID;
      if (!visibleClusterIds.includes(DEMO_CLUSTER_ID)) {
        return emptyAutonomyReport(
          query.period,
          tenantId,
          visibleClusterIds,
        );
      }
      const report = clone(phase4AutonomyReports[query.period]);
      report.tenant_id = tenantId;
      report.cluster_ids = report.cluster_ids.filter((clusterId) =>
        visibleClusterIds.includes(clusterId),
      );
      return report;
    },
    getOperationsAnalytics: async (query, signal) => {
      await wait(signal);
      if (query.clusterId) {
        scope(query.clusterId);
      }
      const visibleClusterIds = query.clusterId
        ? [query.clusterId]
        : (auth?.clusterIds ?? clusters.map((cluster) => cluster.id));
      const report = clone(phase4OperationsAnalytics);
      report.tenant_id = auth?.tenantId ?? DEMO_TENANT_ID;
      report.filters = {
        cluster_ids: visibleClusterIds,
        scenario: query.scenario ?? null,
        provider_family: query.providerFamily ?? null,
        model_family: query.modelFamily ?? null,
        action_id: query.actionId ?? null,
      };
      report.window.period = query.period;
      return report;
    },
    subscribeWorkflowEvents: async (onEvent, signal) => {
      await new Promise<void>((resolve) => {
        let index = 0;
        const emit = () => {
          if (signal.aborted) {
            resolve();
            return;
          }
          const allowed = phase1WorkflowEvents.filter(
            (event) =>
              !auth || auth.clusterIds.includes(event.cluster_id),
          );
          if (allowed.length > 0) {
            onEvent(clone(allowed[index % allowed.length]));
            index += 1;
          }
        };
        const timer = window.setInterval(emit, 4_000);
        const stop = () => {
          window.clearInterval(timer);
          resolve();
        };
        signal.addEventListener("abort", stop, { once: true });
        window.setTimeout(emit, 250);
      });
    },
  };
}
