import { Activity, ChevronRight, RefreshCw, ShieldAlert, ShieldCheck } from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import { Link, useLocation, useNavigate, useParams, useSearchParams } from "react-router-dom";

import { createSupervisedSreApi } from "@/api/supervisedClient";
import type {
  ActionPlanView,
  ActionReadinessView,
  QuarantinePage,
  ResourceQuarantine,
} from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { PageHeader } from "@/components/PageHeader";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { resourcePath } from "@/context/workspaceScope";
import { useOptionalWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { ApprovalPanel } from "@/features/approvals/ApprovalPanel";
import { AuditTimeline } from "@/features/audit/AuditTimeline";
import { SubmissionRecoveryPanel } from "@/features/executions/SubmissionRecoveryPanel";
import { useExecutionSubmission } from "@/features/executions/useExecutionSubmission";
import { PlanDetail } from "@/features/plans/PlanDetail";
import { supportedPlanReview } from "@/features/plans/planActionReview";
import { PlanActionReadiness } from "@/features/plans/PlanActionReadiness";
import { firstReadinessExpiry, planApprovalChecksPass, planNavigationSearch, planReadinessSatisfied, planScopeObject } from "@/features/plans/planReadinessPresentation";
import { useReadinessExpiry } from "@/features/incidents/useReadinessExpiry";
import { ActionReadinessScopeError, loggerQualificationSummary } from "@/features/incidents/actionReadinessPresentation";
import { ObjectScopeBoundary } from "@/features/scope/ObjectScopeBoundary";
import { ChangeDetailTool } from "@/features/change-management/ChangeDetailTool";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import {
  formatTimestamp,
  shortDigest,
} from "@/features/plans/planPresentation";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useSupervisedApi as useActionApi } from "@/hooks/useSupervisedApi";
import { useActionReadinessMessages } from "@/i18n/actionReadinessMessages";
import { useClusterScope } from "@/hooks/useClusterScope";

function useSupervisedApi() {
  const auth = useAuth();
  const api = useMemo(
    () =>
      auth.requestContext
        ? createSupervisedSreApi(auth.requestContext)
        : undefined,
    [auth.requestContext],
  );
  return { auth, api };
}

export function ChangeCenterPage() {
  const { clusterId } = useClusterScope();
  return (
    <div className="page">
      <PageHeader
        description="安排变更窗口，核对执行计划，追踪验证、回滚和审批记录。"
        title="变更中心"
      />
      <aside className="change-guardrail" aria-label="变更审批要求">
        <ShieldCheck aria-hidden="true" size={16} />
        <div>
          <strong>R1 / R2 需人工审批</strong>
          <p>控制平面审核变更，独立执行器按批准范围执行。外部系统也须经过审批。</p>
        </div>
      </aside>
      <section className="change-entry-grid" aria-label="变更工作流">
        <ChangeDestination
          title="Runbook 库"
          description="查看操作步骤，对比不可变版本之间的差异。"
          to="/changes/runbooks"
        />
        <ChangeDestination
          title="变更日历"
          description="查看维护窗口、冻结期、黑名单和资源并发限制。"
          to="/changes/calendar"
        />
        <ChangeDestination
          title="Runbook 排程"
          description="预演窗口和资源冲突，创建、暂停或接管排程。"
          to="/changes/schedules"
        />
        <RecordLookup
          title="变更计划"
          description="核对计划步骤、脱敏差异、证据、风险评估和回滚方式。"
          inputLabel="计划 ID"
          action="查看计划"
          path="/changes/plans"
        />
        <RecordLookup
          title="执行进度"
          description="跟踪预检查、执行意图、应用、验证、回滚及人工接管状态。"
          inputLabel="执行 ID"
          action="查看进度"
          path="/changes/executions"
        />
        <RecordLookup
          title="审计记录"
          description="按关联 ID 查找发起人、审批人、策略、证据和错误。"
          inputLabel="关联 ID"
          action="查询记录"
          path="/changes/audit"
        />
        <ChangeDestination
          title="隔离清单"
          description="查看回滚失败后仍被隔离的资源，凭证据申请解除隔离。"
          to={clusterId ? `/changes/quarantines?cluster_id=${encodeURIComponent(clusterId)}` : undefined}
        />
      </section>
    </div>
  );
}

export function PlanPage() {
  const { planId = "" } = useParams();
  const context = useActionApi();
  const scope = useOptionalWorkspaceScope();
  const location = useLocation();
  return <PlanPageSession key={`${context.identityKey}:${scope?.scopeKey ?? location.search}:${planId}`}
    {...context} planId={planId} />;
}

function PlanPageSession({ planId, auth, api, identityKey }: ReturnType<typeof useActionApi> & { planId: string }) {
  const navigate = useNavigate();
  const scope = useOptionalWorkspaceScope();
  const location = useLocation();
  const m = useActionReadinessMessages();
  const [message, setMessage] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [readiness, setReadiness] = useState<{ owner: ActionPlanView; views?: readonly ActionReadinessView[] }>();
  const pending = useRef<AbortController | undefined>(undefined);
  useEffect(() => () => pending.current?.abort(), []);
  const tenantId = auth.session?.tenantId;
  const claims = JSON.stringify([...(auth.session?.clusterIds ?? [])].sort());
  const load = useCallback(async (signal: AbortSignal) => {
    if (!api || !planId) throw new Error("Plan unavailable");
    const value = await api.getPlan(planId, signal);
    if (value.plan.id !== planId || value.plan.tenant_id !== tenantId ||
        !(JSON.parse(claims) as string[]).includes(value.plan.cluster_id)) throw new ActionReadinessScopeError();
    return value;
  }, [api, claims, planId, tenantId]);
  const resource = useAsyncResource(load);
  const view = resource.error ? undefined : resource.data;
  const snapshots = readiness && readiness.owner === view ? readiness.views : undefined;
  const expired = useReadinessExpiry(firstReadinessExpiry(snapshots));
  const onReadiness = useCallback((owner: ActionPlanView, views?: readonly ActionReadinessView[]) => {
    setReadiness({ owner, views });
  }, []);
  const roles = auth.session?.roles ?? [];
  const reviewSupported = Boolean(view && supportedPlanReview(view.plan));
  const dispatchAllowed = Boolean(view && reviewSupported &&
    (roles.includes("operator") || roles.includes("rocketmq:operate")) &&
    !expired && planReadinessSatisfied(view.plan, snapshots));
  const openExecution = (executionId: string) => {
    if (view) navigate(`/changes/executions/${encodeURIComponent(executionId)}${planNavigationSearch(view.plan, scope?.window)}`);
  };
  const submission = useExecutionSubmission({
    api, view,
    owner: {
      tenantId: tenantId ?? "", subject: auth.session?.subject ?? "",
      clusterId: view?.plan.cluster_id ?? "", principalKey: identityKey,
      scopeKey: scope?.scopeKey ?? location.search,
    },
    enabled: dispatchAllowed && !busy && !resource.loading,
    onAccepted: openExecution,
  });

  const mutate = async (operation: (signal: AbortSignal) => Promise<void>) => {
    if (pending.current || resource.loading) return;
    const controller = new AbortController();
    pending.current = controller;
    setBusy(true);
    setMessage(undefined);
    try {
      await operation(controller.signal);
      if (controller.signal.aborted) return;
      await resource.reload();
    } catch (reason) {
      if (controller.signal.aborted) return;
      setMessage(reason instanceof ActionReadinessScopeError ? m.scopeMismatch : m.rejected);
    } finally {
      if (pending.current === controller) {
        pending.current = undefined;
        if (!controller.signal.aborted) setBusy(false);
      }
    }
  };

  if (!view) {
    return <LoadState title="计划详情" error={resource.error ? m.readFailure : undefined} onRetry={() => void resource.reload()} />;
  }

  const canApprove =
    roles.includes("approver") || roles.includes("rocketmq:approve");
  const canExecute = dispatchAllowed && submission.canSubmit;
  const approvalReady = !expired && planApprovalChecksPass(view.plan, snapshots, auth.session?.subject ?? "");
  const canReject = canApprove && auth.session?.subject !== view.plan.created_by;

  return (
    <ObjectScopeBoundary object={planScopeObject(view.plan)}>
    {!resource.error && !resource.loading && !busy && (
      <ChangeDetailTool name="get_plan_status" description="Read the current plan state, risk, critic gate and recorded approval decision."
        binding={JSON.stringify([planId, view.plan.version])} summary={{ id: planId, status: view.plan.status,
          version: view.plan.version, risk: view.risk, critic: view.critic_state,
          first_dispatch_ready: !expired && snapshots ? planReadinessSatisfied(view.plan, snapshots) : null,
          logger_qualifications: !expired && snapshots ? snapshots.flatMap(row => {
            const summary = loggerQualificationSummary(row);
            return summary ? [{ step_id: row.binding.plan_step_id, ...summary }] : [];
          }) : null,
          approval: view.latest_approval?.plan_id === planId && view.latest_approval.tenant_id === tenantId &&
            view.latest_approval.cluster_id === view.plan.cluster_id && view.latest_approval.plan_hash === view.plan.plan_hash
            ? view.latest_approval.decision : null, expires_at: view.plan.expires_at }} />
    )}
    <div className="page">
      <PageHeader
        actions={
          <Button disabled={busy || submission.busy || resource.loading} onClick={() => void resource.reload()} size="sm" variant="outline">
            <RefreshCw size={14} />
            刷新
          </Button>
        }
        description={`Plan ${shortDigest(view.plan.id)} · 绑定 Incident ${shortDigest(view.plan.incident_id)}`}
        title="变更计划详情"
      />
      {api && <PlanActionReadiness view={view} api={api} subject={auth.session?.subject ?? ""}
        disabled={resource.loading || busy || submission.busy} onReadiness={onReadiness} />}
      <SubmissionRecoveryPanel submission={submission} onOpen={openExecution} />
      <div className="plan-approval-layout">
        <main>
          <PlanDetail view={view} />
        </main>
        <ApprovalPanel
          key={view.plan.plan_hash + view.precondition_hash}
          readOnly={!reviewSupported}
          busy={busy || submission.busy || resource.loading}
          canApprove={canApprove}
          approvalReady={approvalReady}
          canReject={canReject}
          approvalBlockedMessage={!approvalReady ? auth.session?.subject === view.plan.created_by
            ? m.independentApprover : m.approvalBasisBlocked : undefined}
          canExecute={canExecute}
          canCriticReview={reviewSupported && view.plan.status === "needs_critic" &&
            (roles.includes("operator") || roles.includes("rocketmq:operate"))}
          dispatchBlockedMessage={!canExecute ? m.planReadinessBlocked : undefined}
          message={message}
          onCriticReview={() =>
            mutate(async (signal) => {
              await api?.reviewPlanWithCritic(planId, {
                plan_hash: view.plan.plan_hash,
              }, signal);
              if (signal.aborted) return;
              setMessage("Critic review 已刷新");
            })
          }
          onDecision={(decision, request) =>
            mutate(async (signal) => {
              if (decision === "approve") {
                await api?.approvePlan(planId, request, signal);
              } else {
                await api?.rejectPlan(planId, request, signal);
              }
              if (signal.aborted) return;
              setMessage(decision === "approve" ? "计划已批准" : "计划已拒绝");
            })
          }
          onExecute={async (preconditionHash) => {
            // Pin an implicit default window in the URL before the first POST.
            // Refresh must recover this exact owner, not a newly computed window.
            if (scope && !scope.invalid) navigate({
              pathname: location.pathname, search: scope.searchFor(location.search), hash: location.hash,
            }, { replace: true });
            await submission.submit(preconditionHash);
          }}
          view={view}
        />
      </div>
    </div>
    </ObjectScopeBoundary>
  );
}

export { ExecutionPage } from "./ExecutionObservationPage";

export function AuditPageView() {
  const { correlationId = "" } = useParams();
  const { api, auth } = useSupervisedApi();
  const scope = useClusterScope();
  const [searchParams] = useSearchParams();
  const load = useCallback(async (signal: AbortSignal) => {
    if (!api || !correlationId) throw new Error("审计详情不可用");
    const result = await api.getAudit(correlationId, signal);
    if (result.correlation_id !== correlationId) throw new Error("审计范围不匹配");
    return result;
  }, [api, correlationId]);
  const resource = useAsyncResource(load);
  const audit = resource.error ? undefined : resource.data;

  if (!audit) {
    return <LoadState title="审计详情" error={resource.error ? "审计加载失败" : undefined} onRetry={() => void resource.reload()} />;
  }
  const authorizedItems = audit.items.filter((item) => item.correlation_id === correlationId && item.tenant_id === auth.session?.tenantId
    && auth.hasClusterScope(item.cluster_id)
    && scope.clusters.some((cluster) => cluster.id === item.cluster_id && cluster.tenant_id === item.tenant_id));
  const selectedCluster = searchParams.has("cluster_id") ? scope.clusterId : authorizedItems[0]?.cluster_id;
  const items = authorizedItems.filter((item) => item.cluster_id === selectedCluster);
  const auditScope = items[0] ?? authorizedItems[0] ?? audit.items[0];
  const filtered = items.length !== audit.items.length;
  return (
    <ObjectScopeBoundary object={auditScope}>
    {!resource.loading && selectedCluster && auth.hasClusterScope(selectedCluster) && (
      <ChangeDetailTool name="get_scoped_audit_summary" description="Read audit event categories and times for this correlation in the selected cluster."
        binding={JSON.stringify([correlationId, selectedCluster])} summary={{ partial: audit.partial || filtered,
          event_count: items.length, events: items.map(({ event_kind, occurred_at }) => ({ event_kind, occurred_at })) }} />
    )}
    <div className="page">
      <PageHeader
        description="完整展示人、策略、计划、Evidence、执行结果与人工隔离操作，不显示凭据或目标配置全文。"
        title="审计详情"
      />
      {filtered && <p className="inline-alert warning" role="status">仅展示当前授权租户和集群内的审计记录；其他范围的记录已过滤。</p>}
      <AuditTimeline audit={{ ...audit, items, partial: audit.partial || filtered }} />
    </div>
    </ObjectScopeBoundary>
  );
}

export function QuarantinePageView() {
  const { api, auth } = useSupervisedApi();
  const scope = useClusterScope();
  const [searchParams, setSearchParams] = useSearchParams();
  const availableClusters = scope.clusters.filter((cluster) => auth.hasClusterScope(cluster.id)
    && cluster.tenant_id === auth.session?.tenantId);
  const explicitCluster = searchParams.has("cluster_id");
  const legacyValues = searchParams.getAll("cluster");
  const legacyCluster = legacyValues[0]?.trim();
  const validLegacyCluster = legacyValues.length === 1 && legacyCluster !== undefined
    && auth.hasClusterScope(legacyCluster)
    && availableClusters.some((cluster) => cluster.id === legacyCluster);
  const invalidLegacyCluster = !explicitCluster && legacyValues.length > 0 && !validLegacyCluster;
  const clusterId = invalidLegacyCluster ? ""
    : !explicitCluster && validLegacyCluster ? legacyCluster : scope.clusterId;
  const [selection, setSelection] = useState<{ owner: typeof api; clusterId: string; value: ResourceQuarantine }>();
  const selected = selection && selection.owner === api && selection.clusterId === clusterId ? selection.value : undefined;
  const [reason, setReason] = useState("");
  const [evidence, setEvidence] = useState("");
  const [message, setMessage] = useState<string>();

  useEffect(() => {
    if (!searchParams.has("cluster") || invalidLegacyCluster) return;
    const next = new URLSearchParams(searchParams);
    next.delete("cluster");
    if (!explicitCluster && validLegacyCluster) {
      next.set("cluster_id", legacyCluster);
      next.delete("resource_kind");
      next.delete("resource_key");
    }
    setSearchParams(next, { replace: true });
  }, [explicitCluster, invalidLegacyCluster, legacyCluster, searchParams, setSearchParams, validLegacyCluster]);

  const load = useCallback((signal: AbortSignal) => {
    if (!api || !clusterId) return Promise.resolve<QuarantinePage>({
      schema_version: "rocketmq-sre.resource-quarantine-page.v1", items: [], partial: false,
    });
    return api.listQuarantines(clusterId, true, signal);
  }, [api, clusterId]);
  const resource = useAsyncResource(load);
  const requestedResource = scope.urlContext?.resourceKind !== "cluster" && scope.urlContext ? resourcePath(scope.urlContext) : undefined;
  const items = resource.data?.items.filter((item) => item.cluster_id === clusterId
    && item.tenant_id === auth.session?.tenantId
    && (!requestedResource || item.resource_key === requestedResource)) ?? [];
  const permitted = availableClusters.some(cluster => cluster.id === clusterId);
  usePageSnapshot("list_visible_quarantines", "List current and cleared quarantines matching this cluster and resource.",
    permitted ? JSON.stringify([clusterId, requestedResource]) : undefined,
    resource.data && !resource.error && !resource.loading ? {
      partial: resource.data.partial, quarantines: items.map(item => ({
        id: item.id, state: item.cleared_at ? "cleared" : "active", created_at: item.created_at, cleared_at: item.cleared_at ?? null,
      })),
    } : undefined);

  useEffect(() => {
    setSelection(undefined);
    setReason("");
    setEvidence("");
    setMessage(undefined);
  }, [clusterId]);

  const clear = async () => {
    if (!api || !selected || reason.trim().length < 8) return;
    try {
      await api.clearQuarantine(selected.id, {
        reason: reason.trim(),
        evidence_ids: evidence
          .split(/[,\s]+/)
          .map((item) => item.trim())
          .filter(Boolean),
      });
      setMessage("隔离解除请求已审计并完成");
      setSelection(undefined);
      setReason("");
      setEvidence("");
      resource.reload();
    } catch (failure) {
      setMessage(failure instanceof Error ? failure.message : "隔离解除失败");
    }
  };

  return (
    <div className="page">
      <PageHeader
        actions={
          <select
            aria-label="隔离集群"
            className="native-select"
            onChange={(event) => {
              const value = event.target.value;
              const next = new URLSearchParams(searchParams);
              next.delete("cluster");
              next.set("cluster_id", value);
              next.delete("resource_kind");
              next.delete("resource_key");
              setSearchParams(next);
            }}
            value={clusterId}
          >
            <option disabled value="">选择授权集群</option>
            {availableClusters.map((cluster) => (
              <option key={cluster.id} value={cluster.id}>
                {cluster.external_cluster_key}
              </option>
            ))}
          </select>
        }
        description="Quarantine 独立于临时锁持久化；解除必须提交原因和验证 Evidence。"
        title="资源隔离与人工接管"
      />
      {invalidLegacyCluster && <p className="inline-alert warning" role="alert">旧链接中的集群范围无效或未授权，请选择授权集群。</p>}
      {Boolean(resource.error) && <p className="inline-alert warning" role="alert">隔离清单加载失败，请刷新后重试。</p>}
      {message && <p className="inline-alert warning">{message}</p>}
      <div className="quarantine-layout">
        <section className="data-surface">
          <header className="surface-heading">
            <div>
              <h2>隔离资源</h2>
              <p>回滚失败后，即使临时 lock 已释放，新的 Plan/Execution 仍会被阻断。</p>
            </div>
            <span>{resource.loading && !resource.data ? "正在读取…" : resource.error ? "不可用" : `${items.length} items`}</span>
          </header>
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>资源</th>
                  <th>原因</th>
                  <th>创建时间</th>
                  <th>状态</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {items.map((item) => (
                  <tr key={item.id}>
                    <td>
                      <strong>{item.resource_key}</strong>
                      <code className="table-subline">{item.action_id ?? "unknown action"}</code>
                    </td>
                    <td>{item.reason_code}</td>
                    <td>{formatTimestamp(item.created_at)}</td>
                    <td>
                      <Badge variant={item.cleared_at ? "secondary" : "destructive"}>
                        {item.cleared_at ? "已解除" : "隔离中"}
                      </Badge>
                    </td>
                    <td>
                      <Button
                        disabled={Boolean(item.cleared_at)}
                        onClick={() => {
                          setSelection({ owner: api, clusterId, value: item });
                          setReason("");
                          setEvidence("");
                          setMessage(undefined);
                        }}
                        size="sm"
                        variant="outline"
                      >
                        人工接管
                      </Button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {!resource.loading && !resource.error && !invalidLegacyCluster && items.length === 0 && (
            <div className="compact-empty">当前集群没有资源隔离记录。</div>
          )}
        </section>

        <aside className="data-surface quarantine-clear-panel">
          <header className="surface-heading">
            <div>
              <h2>解除隔离</h2>
              <p>仅接受明确原因和 Evidence ID，不提供命令输入框。</p>
            </div>
          </header>
          {selected ? (
            <div className="approval-body">
              <code>{selected.resource_key}</code>
              <label className="form-field">
                <span>解除原因</span>
                <textarea
                  onChange={(event) => setReason(event.target.value)}
                  placeholder="说明人工修复、验证结果与风险"
                  value={reason}
                />
              </label>
              <label className="form-field">
                <span>验证 Evidence IDs（逗号分隔）</span>
                <input
                  className="text-input"
                  onChange={(event) => setEvidence(event.target.value)}
                  value={evidence}
                />
              </label>
              <Button
                disabled={reason.trim().length < 8 || evidence.trim().length === 0}
                onClick={() => void clear()}
                variant="destructive"
              >
                确认解除隔离
              </Button>
            </div>
          ) : (
            <div className="compact-empty">选择一条未解除记录开始人工接管。</div>
          )}
        </aside>
      </div>
    </div>
  );
}

function ChangeDestination({ title, description, to }: {
  title: string;
  description: string;
  to?: string;
}) {
  const summary = <div><h2>{title}</h2><p>{description}</p></div>;
  if (!to) {
    return (
      <div className="change-entry-row">
        {summary}
        <span className="change-entry-unavailable">请先选择集群</span>
      </div>
    );
  }
  return (
    <Link className="change-entry-row change-entry-link" to={to} aria-label={title}>
      {summary}
      <ChevronRight aria-hidden="true" size={16} />
    </Link>
  );
}

function RecordLookup({ title, description, inputLabel, action, path }: {
  title: string;
  description: string;
  inputLabel: string;
  action: string;
  path: string;
}) {
  const navigate = useNavigate();
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const id = new FormData(event.currentTarget).get("id");
    if (typeof id === "string" && id.trim()) {
      navigate(`${path}/${encodeURIComponent(id.trim())}`);
    }
  };
  return (
    <div className="change-entry-row">
      <div><h2>{title}</h2><p>{description}</p></div>
      <form aria-label={title} onSubmit={submit}>
        <input
          aria-label={inputLabel}
          className="text-input"
          name="id"
          placeholder={inputLabel}
          required
          pattern={".*\\S.*"}
        />
        <Button type="submit" variant="outline">{action}</Button>
      </form>
    </div>
  );
}

function LoadState({
  title,
  error,
  onRetry,
}: {
  title: string;
  error?: string;
  onRetry: () => void;
}) {
  return (
    <div className="page">
      <PageHeader
        description="正在从 Control Plane 读取受 scope 保护的数据。"
        title={title}
      />
      <div className="state-panel">
        {error ? <ShieldAlert size={20} /> : <Activity size={20} />}
        <div>
          <strong>{error ?? "正在加载…"}</strong>
          <span>{error ? "检查 ID、角色、租户和集群 scope。" : "不会读取任何目标凭据。"}</span>
        </div>
        {error && (
          <Button onClick={onRetry} size="sm" variant="outline">
            重试
          </Button>
        )}
      </div>
    </div>
  );
}
