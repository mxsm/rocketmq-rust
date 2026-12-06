import { useChangeListBinding } from "@/features/change-management/useChangeListBinding";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import {
  ArrowUpRight,
  Cable,
  CheckCircle2,
  CircleOff,
  KeyRound,
  Plus,
  RefreshCw,
  Send,
  TicketCheck,
} from "lucide-react";
import {
  type FormEvent,
  useEffect,
  useMemo,
  useState,
} from "react";
import { Link, useSearchParams } from "react-router-dom";

import { createReleaseManagementApi } from "@/api/releaseManagementClient";
import type {
  IntegrationAdapterKind,
  IntegrationDelivery,
  NotificationAttemptPage,
  IntegrationDescriptor,
  IntegrationTargetView,
  RegisterIntegrationTargetRequest,
} from "@/api/types";
import { NotificationAttemptsPanel, transportLabel } from "@/features/release-management/NotificationAttemptsPanel";
import { useAuth } from "@/auth/AuthContext";
import { PageHeader } from "@/components/PageHeader";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { useSreData } from "@/data/SreDataContext";
import { createMockReleaseManagementApi } from "@/data/phase3ReleaseDemo";
import {
  ChangeClusterSelect,
  ChangeStatePanel,
} from "@/features/change-management/ChangeWorkspace";
import {
  DeliveryStatusBadge,
  ReleaseSafetyBanner,
} from "@/features/release-management/ReleaseWorkspace";
import {
  adapterKindLabel,
  formatReleaseTime,
  integrationEventLabel,
} from "@/features/release-management/releasePresentation";

const defaultEvents: RegisterIntegrationTargetRequest["outbound_events"] =
  [
    "plan_submitted",
    "approval_changed",
    "release_started",
    "release_paused",
    "release_rolling_back",
    "release_completed",
    "manual_takeover_required",
  ];

interface TargetDraft {
  descriptorId: string;
  name: string;
  endpoint: string;
  secretReference: string;
  notificationTargetId: string;
}

const emptyDraft: TargetDraft = {
  descriptorId: "",
  name: "",
  endpoint: "",
  secretReference: "",
  notificationTargetId: "",
};

export function IntegrationManagementPage() {
  const auth = useAuth();
  const { clusters, demoMode } = useSreData();
  const api = useMemo(
    () =>
      auth.requestContext
        ? demoMode
          ? createMockReleaseManagementApi(auth.requestContext)
          : createReleaseManagementApi(auth.requestContext)
        : undefined,
    [auth.requestContext, demoMode],
  );
  const [params, setParams] = useSearchParams();
  const incidentId = params.get("incident_id") || undefined;
  const [clusterId, setClusterId] = useState(params.get("cluster_id") ?? "");
  const [notifications, setNotifications] = useState<NotificationAttemptPage>();
  const [descriptors, setDescriptors] = useState<
    IntegrationDescriptor[]
  >([]);
  const [targets, setTargets] = useState<IntegrationTargetView[]>([]);
  const [deliveries, setDeliveries] = useState<IntegrationDelivery[]>(
    [],
  );
  const [draft, setDraft] = useState<TargetDraft>(emptyDraft);
  const [loading, setLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  const [message, setMessage] = useState<string>();
  const [reloadKey, setReloadKey] = useState(0);

  const { acceptPage, loaded } = useChangeListBinding(clusterId, reloadKey, incidentId ?? "");

  useEffect(() => {
    if (!clusterId && clusters[0]) {
      setClusterId(clusters[0].id);
    }
  }, [clusterId, clusters]);

  useEffect(() => {
    if (!api || !clusterId) {
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    setError(undefined);
    void Promise.all([
      api.listNotificationAttempts(clusterId, incidentId, 200, controller.signal),
      api.listIntegrationDescriptors(controller.signal),
      api.listIntegrationTargets(
        clusterId,
        undefined,
        undefined,
        200,
        controller.signal,
      ),
      api.listIntegrationDeliveries(
        clusterId,
        undefined,
        200,
        controller.signal,
      ),
    ])
      .then(([notificationPage, descriptorItems, targetPage, deliveryPage]) => {
        if (controller.signal.aborted) return;
        if (notificationPage.tenant_id !== auth.session?.tenantId || notificationPage.cluster_id !== clusterId ||
            notificationPage.incident_id !== (incidentId ?? null) || notificationPage.items.some(item => incidentId && item.incident_id !== incidentId)) {
          throw new Error("通知记录与当前事件或集群范围不符。");
        }
        acceptPage({partial: deliveryPage.partial || notificationPage.partial || targetPage.partial});
        setNotifications(notificationPage);
        setDescriptors(descriptorItems);
        setTargets(targetPage.items);
        setDeliveries(deliveryPage.items);
        setDraft((current) => ({
          ...current,
          descriptorId:
            current.descriptorId || descriptorItems[0]?.id || "",
        }));
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted) {
          setError(
            cause instanceof Error
              ? cause.message
              : "集成管理数据暂不可用",
          );
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });
    return () => controller.abort();
  }, [acceptPage, api, auth.session?.tenantId, clusterId, incidentId, reloadKey]);

  const selectedDescriptor = descriptors.find(
    (item) => item.id === draft.descriptorId,
  );

  const channel = selectedDescriptor?.integration_kind === "chat_ops_webhook" ? "signed_webhook" :
    ["email", "pager"].includes(selectedDescriptor?.integration_kind ?? "") ? selectedDescriptor?.integration_kind : undefined;
  const currentNotifications = loaded && !error && !loading ? notifications : undefined;
  const choices = currentNotifications?.targets.filter(target => target.selectable && target.channel === channel) ?? [];
  const selectedTarget = choices.find(target => target.id === draft.notificationTargetId);
  const registerTarget = async (event: FormEvent) => {
    event.preventDefault();
    if (
      !api ||
      !clusterId ||
      !selectedDescriptor ||
      (channel && !selectedTarget) ||
      !isAdapterKind(selectedDescriptor.integration_kind)
    ) {
      setError("请选择可用的版本化集成描述符。");
      return;
    }
    setSubmitting(true);
    setError(undefined);
    setMessage(undefined);
    const request: RegisterIntegrationTargetRequest = {
      cluster_id: clusterId,
      descriptor_id: selectedDescriptor.id,
      descriptor_version: selectedDescriptor.version,
      name: draft.name.trim(),
      adapter_kind: selectedDescriptor.integration_kind,
      endpoint: selectedTarget ? undefined : draft.endpoint.trim(),
      secret_reference: selectedTarget ? null : draft.secretReference.trim() || null,
      notification_target_id: selectedTarget?.id ?? null,
      enabled: true,
      inbound_approval: selectedDescriptor.inbound,
      outbound_events: defaultEvents,
    };
    try {
      await api.registerIntegrationTarget(request);
      setDraft({
        ...emptyDraft,
        descriptorId: selectedDescriptor.id,
      });
      setMessage("集成目标已登记；Secret 只保存引用，不进入页面或日志。");
      setReloadKey((current) => current + 1);
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "集成目标登记失败",
      );
    } finally {
      setSubmitting(false);
    }
  };

  const toggleTarget = async (target: IntegrationTargetView) => {
    if (!api) {
      return;
    }
    setError(undefined);
    try {
      await api.setIntegrationTargetState(target.id, {
        enabled: !target.enabled,
      });
      setMessage(
        `${target.name} 已${target.enabled ? "禁用" : "启用"}。`,
      );
      setReloadKey((current) => current + 1);
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "集成目标状态更新失败",
      );
    }
  };

  const canAcknowledge = auth.session?.roles.some(role =>
    ["operator", "diagnose", "sre-admin", "rocketmq:diagnose", "rocketmq:sre"].includes(role));
  const acknowledge = async (id: string) => {
    if (!api || !currentNotifications?.items.some(item => item.delivery_id === id && item.can_acknowledge)) return;
    setSubmitting(true);
    try {
      await api.acknowledgeNotificationDelivery(id);
      setMessage("已接手此通知关联的事件。");
      setReloadKey(key => key + 1);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "接手失败，请刷新当前事件。");
    } finally {
      setSubmitting(false);
    }
  };
  const scopedDeliveries = deliveries.filter(item => item.tenant_id === auth.session?.tenantId && item.cluster_id === clusterId);
  usePageSnapshot("get_delivery_summary", "Read scoped integration and incident notification attempts, configuration checks, transport, signed receiver receipts and delivery-linked human acknowledgement.", loaded?.key,
    loaded && !error && !loading ? {
      partial: loaded.partial || scopedDeliveries.length !== deliveries.length,
      incident_id: incidentId ?? null,
      notification_attempts: currentNotifications?.items.map(({delivery_id, event_id, incident_id, transport_status, channel, http_status, attempt_count, observed_at, signed_received_at, human_acknowledged_at}) =>
        ({delivery_id, event_id, incident_id, transport_status, channel, http_status, attempt_count, observed_at, signed_received_at: signed_received_at ?? null,
          human_acknowledged_at: human_acknowledged_at ?? null, recipient_acknowledged: human_acknowledged_at ? true : null})) ?? [],
      notification_targets: currentNotifications?.targets.map(({id, channel, enabled, selectable, last_transport}) => ({id, channel, enabled, selectable, last_transport})) ?? [],
      configuration_checks: currentNotifications?.config_checks ?? [],
      deliveries: scopedDeliveries.map(item => {
        const channel = descriptors.find(d => d.id === item.descriptor_id && d.version === item.descriptor_version)?.integration_kind;
        return { id: item.id, status: item.status, attempt_count: item.attempt_count,
          channel: channel && isAdapterKind(channel) ? channel : null, recipient_acknowledged: null };
      }),
    } : undefined);

  return (
    <div className="page change-page release-page">
      <PageHeader
        title="外部协作集成"
        description="管理版本化 adapter、集群范围、outbox 投递和外部审批入口。Secret、token 与目标凭据不会显示在工作台。"
        actions={
          <div className="release-header-actions">
            <ChangeClusterSelect
              clusters={clusters}
              value={clusterId}
              onValueChange={id => {
                setClusterId(id);
                setParams({cluster_id: id});
                setDraft(emptyDraft);
              }}
            />
            <Button
              aria-label="刷新集成状态"
              onClick={() => setReloadKey((current) => current + 1)}
              size="icon"
              variant="outline"
            >
              <RefreshCw aria-hidden="true" size={15} />
            </Button>
          </div>
        }
      />
      <ReleaseSafetyBanner />

      {loading && (
        <ChangeStatePanel
          state="loading"
          title="正在读取集成台账"
          detail="同时查询 descriptor、目标和 outbox 投递。"
        />
      )}
      {error && (
        <ChangeStatePanel
          state="error"
          title="集成管理暂不可用"
          detail={error}
        />
      )}
      {message && (
        <div className="form-message success" role="status">
          {message}
        </div>
      )}

      <section className="integration-descriptor-strip">
        {descriptors.map((descriptor) => (
          <article key={descriptor.id}>
            <span className="integration-icon">
              {descriptor.inbound ? (
                <TicketCheck aria-hidden="true" size={17} />
              ) : (
                <Send aria-hidden="true" size={17} />
              )}
            </span>
            <div>
              <strong>
                {isAdapterKind(descriptor.integration_kind)
                  ? adapterKindLabel(descriptor.integration_kind)
                  : descriptor.integration_kind}
              </strong>
              <small>
                {descriptor.version} · {descriptor.owner}
              </small>
            </div>
            <Badge variant={descriptor.inbound ? "info" : "outline"}>
              {descriptor.inbound ? "IN + OUT" : "OUTBOUND"}
            </Badge>
          </article>
        ))}
      </section>

      <div className="integration-workspace">
        <section className="integration-target-panel">
          <header>
            <div>
              <h2>集群集成目标</h2>
              <p>页面只展示能力与投递状态，不展示 endpoint 或 Secret 引用。</p>
            </div>
            <Badge variant="secondary">{targets.length} TARGETS</Badge>
          </header>
          <div className="integration-target-list">
            {targets.filter(target => target.tenant_id === auth.session?.tenantId && target.cluster_id === clusterId).map((target) => (
              <article key={target.id}>
                <span
                  className={`target-state-icon ${target.enabled ? "enabled" : "disabled"}`}
                >
                  {target.enabled ? (
                    <CheckCircle2 aria-hidden="true" size={16} />
                  ) : (
                    <CircleOff aria-hidden="true" size={16} />
                  )}
                </span>
                <div className="integration-target-copy">
                  <header>
                    <strong>{target.name}</strong>
                    <Badge
                      variant={target.enabled ? "success" : "secondary"}
                    >
                      {target.enabled ? "ENABLED" : "DISABLED"}
                    </Badge>
                  </header>
                  <span>
                    {adapterKindLabel(target.adapter_kind)} · v
                    {target.descriptor_version}
                  </span>
                  {target.notification_target_id && (() => {
                    const check = currentNotifications?.config_checks.find(item => item.target_id === target.id);
                    const choice = currentNotifications?.targets.find(item => item.id === target.notification_target_id);
                    return <span>配置 {check ? check.valid ? "通过" : "异常" : "未检查"} · 传输 {transportLabel(choice?.last_transport)}</span>;
                  })()}
                  <footer>
                    {target.inbound_approval && (
                      <Badge variant="info">审批输入</Badge>
                    )}
                    <Badge variant="outline">
                      {target.outbound_events.length} events
                    </Badge>
                    <code>{target.id.slice(0, 8)}</code>
                  </footer>
                </div>
                <Button
                  onClick={() => void toggleTarget(target)}
                  size="sm"
                  variant="outline"
                >
                  {target.enabled ? "禁用" : "启用"}
                </Button>
              </article>
            ))}
            {!loading && targets.length === 0 && (
              <ChangeStatePanel
                state="empty"
                title="尚未登记集成目标"
                detail="使用右侧表单登记版本化 adapter。"
              />
            )}
          </div>
        </section>

        <section className="integration-composer-panel">
          <header>
            <span className="composer-icon">
              <Plus aria-hidden="true" size={17} />
            </span>
            <div>
              <h2>登记集成目标</h2>
              <p>只接受结构化字段和 Secret 引用；不接受凭据正文。</p>
            </div>
          </header>
          <form className="change-form" onSubmit={registerTarget}>
            <label className="span-2">
              <span>Adapter descriptor</span>
              <Select
                value={draft.descriptorId}
                onValueChange={(value) =>
                  setDraft((current) => ({
                    ...current,
                    descriptorId: value,
                    notificationTargetId: "",
                  }))
                }
              >
                <SelectTrigger aria-label="Adapter descriptor">
                  <SelectValue placeholder="选择版本化 adapter" />
                </SelectTrigger>
                <SelectContent>
                  {descriptors.map((descriptor) => (
                    <SelectItem key={descriptor.id} value={descriptor.id}>
                      {descriptor.integration_kind} · {descriptor.version}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </label>
            <label className="span-2">
              <span>目标名称</span>
              <input
                maxLength={128}
                onChange={(event) =>
                  setDraft((current) => ({
                    ...current,
                    name: event.target.value,
                  }))
                }
                placeholder="例如：生产变更工单"
                required
                value={draft.name}
              />
            </label>
            {channel ? (
              <label className="span-2">
                <span>通知目标</span>
                <select required aria-label="通知目标" value={selectedTarget?.id ?? ""} onChange={event => setDraft(current => ({...current, notificationTargetId: event.target.value}))}>
                  <option value="">{choices.length ? "选择已启用的目标" : "此集群没有可用的同渠道目标"}</option>
                  {choices.map(target => <option key={target.id} value={target.id}>{target.name}</option>)}
                </select>
              </label>
            ) : <>
            <label className="span-2">
              <span>Adapter endpoint</span>
              <input
                maxLength={2048}
                onChange={(event) =>
                  setDraft((current) => ({
                    ...current,
                    endpoint: event.target.value,
                  }))
                }
                placeholder="https://itsm.example/sre/events"
                required
                type="url"
                value={draft.endpoint}
              />
            </label>
            <label className="span-2">
              <span>Secret 引用（可选，不是 Secret）</span>
              <span className="input-with-icon">
                <KeyRound aria-hidden="true" size={14} />
                <input
                  maxLength={512}
                  onChange={(event) =>
                    setDraft((current) => ({
                      ...current,
                      secretReference: event.target.value,
                    }))
                  }
                  placeholder="vault://rocketmq-sre/adapter/signing-key"
                  value={draft.secretReference}
                />
              </span>
            </label>
            </>}
            <Button
              className="span-2"
              disabled={submitting || Boolean(channel && !selectedTarget)}
              type="submit"
            >
              <Cable aria-hidden="true" size={15} />
              {submitting ? "正在登记…" : "登记集成目标"}
            </Button>
          </form>
        </section>
      </div>

      <NotificationAttemptsPanel key={incidentId ?? ""} page={currentNotifications} incidentId={incidentId}
        onAcknowledge={canAcknowledge ? acknowledge : undefined} submitting={submitting}
        onFilter={id => setParams(id ? {cluster_id: clusterId, incident_id: id} : {cluster_id: clusterId})}/>
      <section className="integration-delivery-panel">
        <header>
          <div>
            <h2>协作事件投递</h2>
            <p>重试只重放同一幂等事件，不会重复审批或执行。</p>
          </div>
          <Badge variant="outline">{deliveries.length} DELIVERIES</Badge>
        </header>
        <div className="integration-delivery-table" role="table">
          <div className="integration-delivery-head" role="row">
            <span>事件</span>
            <span>目标</span>
            <span>状态</span>
            <span>尝试</span>
            <span>时间</span>
            <span aria-label="详情" />
          </div>
          {deliveries.map((delivery) => (
            <div
              className="integration-delivery-row"
              key={delivery.id}
              role="row"
            >
              <div>
                <strong>
                  {integrationEventLabel(delivery.event_kind)}
                </strong>
                <span>{delivery.sanitized_summary}</span>
              </div>
              <code>{delivery.target_id.slice(0, 8)}</code>
              <DeliveryStatusBadge status={delivery.status} />
              <span>{delivery.attempt_count}</span>
              <time dateTime={delivery.created_at}>
                {formatReleaseTime(
                  delivery.delivered_at ??
                    delivery.next_attempt_at ??
                    delivery.created_at,
                )}
              </time>
              {delivery.deep_link.startsWith("/changes/") ? (
                <Button asChild size="icon" variant="ghost">
                  <Link
                    aria-label="打开关联发布"
                    to={delivery.deep_link}
                  >
                    <ArrowUpRight aria-hidden="true" size={15} />
                  </Link>
                </Button>
              ) : (
                <span />
              )}
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}

function isAdapterKind(value: string): value is IntegrationAdapterKind {
  return [
    "mock_itsm",
    "signed_webhook_itsm",
    "chat_ops_webhook",
    "pager",
    "email",
  ].includes(value);
}
