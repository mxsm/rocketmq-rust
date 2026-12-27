import {
  ChevronRight,
  Circle,
  CircleDot,
  Copy,
  RefreshCw,
  ShieldCheck,
  TriangleAlert,
} from "lucide-react";
import { useCallback, useMemo, useState } from "react";

import { FleetHealthOverview } from "@/components/HealthOverview";
import { PageHeader } from "@/components/PageHeader";
import {
  AvailabilityBadge,
  StatusBadge,
} from "@/components/StatusBadge";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@/components/ui/tabs";
import { useSreData } from "@/data/SreDataContext";
import { DutyQueue } from "@/features/investigations/DutyQueue";
import { CapabilityQualitySummary } from "@/features/capabilities/CapabilityQualitySummary";
import {
  fleetQuality,
  sourceAge,
  sourceGap,
  summarizeCapability,
} from "@/features/fleet/healthQuality";
import { healthQualityMessages } from "@/i18n/healthQualityMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";
import { useClusterCapabilitySnapshots } from "@/features/fleet/useClusterCapabilitySnapshots";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import {
  dataQualityLabel,
  filterAndSortClusters,
  projectFleetHealth,
  uniqueClusterValues,
} from "@/features/fleet/clusterFilters";
import "@/features/fleet/healthQuality.css";

export function OverviewPage() {
  const { clusters, loading, error, refresh, api } = useSreData();
  const { locale, formatDateTime } = useOperatorPreferences();
  const m = healthQualityMessages(locale);
  const [environment, setEnvironment] = useState("all");
  const [region, setRegion] = useState("all");
  const [tenant, setTenant] = useState("all");
  const [version, setVersion] = useState("all");
  const [selectedId, setSelectedId] = useState<string>();
  const loadFleet = useCallback(
    (signal: AbortSignal) =>
      api.getFleetHealth(region === "all" ? undefined : region, signal),
    [api, region],
  );
  const fleet = useAsyncResource(loadFleet);
  const loadQuality = useCallback(
    (signal: AbortSignal) =>
      api.getFleetHealthQuality(region === "all" ? undefined : region, signal),
    [api, region],
  );
  const quality = useAsyncResource(loadQuality);
  const scores = fleet.error || fleet.loading || quality.loading ? undefined : fleet.data;
  const assessments = quality.error || quality.loading ? undefined : quality.data;
  const { capacities, health: fleetHealth } = useMemo(
    () => fleetQuality(clusters, scores, assessments, m),
    [clusters, scores, assessments, m],
  );
  const fleetHealthError = fleet.error ? "Fleet 健康评分暂不可用" : undefined;

  const filteredClusters = useMemo(
    () =>
      filterAndSortClusters(
        clusters,
        { environment, region, tenant, version },
        fleetHealth,
      ),
    [clusters, environment, fleetHealth, region, tenant, version],
  );
  const environments = useMemo(
    () => uniqueClusterValues(clusters, (cluster) => cluster.environment),
    [clusters],
  );
  const regions = useMemo(
    () => uniqueClusterValues(clusters, (cluster) => cluster.region),
    [clusters],
  );
  const tenants = useMemo(
    () => uniqueClusterValues(clusters, (cluster) => cluster.tenant_id),
    [clusters],
  );
  const versions = useMemo(
    () =>
      uniqueClusterValues(
        clusters,
        (cluster) => cluster.rocketmq_version,
      ),
    [clusters],
  );
  const visibleFleetHealth = useMemo(
    () => projectFleetHealth(fleetHealth, filteredClusters),
    [fleetHealth, filteredClusters],
  );
  const healthByCluster = useMemo(
    () =>
      new Map(
        fleetHealth?.clusters.map((cluster) => [
          cluster.cluster_id,
          cluster,
        ]),
      ),
    [fleetHealth],
  );

  const capabilities = useClusterCapabilitySnapshots(
    filteredClusters.map((cluster) => cluster.id),
  );
  const capabilityMap = capabilities.data?.snapshots ?? {};
  const capabilityError =
    capabilities.data?.unavailable || capabilities.error
      ? "部分集群尚无能力快照；对应字段保持“未采集”。"
      : undefined;
  const selected =
    filteredClusters.find((cluster) => cluster.id === selectedId) ??
    filteredClusters[0];
  const selectedCapability = selected
    ? capabilityMap[selected.id]
    : undefined;
  const summary = summarizeCapability(selectedCapability, m);
  const total = (state: string) => filteredClusters.filter((item) => item.state === state).length;

  return (
    <div className="page command-center-page">
      <PageHeader
        title="集群战情台"
        description="查看待跟进的事件与调查，核对集群的只读接入和证据覆盖情况。"
        actions={
          <Button
            disabled={loading || capabilities.loading || fleet.loading || quality.loading}
            variant="outline"
            onClick={() => {
              void refresh();
              void fleet.reload();
              void quality.reload();
            }}
          >
            <RefreshCw
              aria-hidden="true"
              className={loading ? "spin" : undefined}
              size={15}
            />
            {m.refresh}
          </Button>
        }
      />

      <DutyQueue />
      <CapabilityQualitySummary />

      <section
        aria-label="Fleet 筛选"
        className="operator-filter-bar overview-filter-bar"
      >
        <FilterSelect
          label="环境"
          value={environment}
          values={environments}
          onChange={setEnvironment}
        />
        <FilterSelect
          label="区域"
          value={region}
          values={regions}
          onChange={setRegion}
        />
        <FilterSelect
          label="租户"
          value={tenant}
          values={tenants}
          onChange={setTenant}
        />
        <FilterSelect
          label="RocketMQ 版本"
          value={version}
          values={versions}
          onChange={setVersion}
        />
        <div className="operator-filter-result">
          <span>排序</span>
          <strong>最严重优先 · {filteredClusters.length} 个结果</strong>
        </div>
      </section>

      {error && (
        <div className="inline-alert warning" role="status">
          <TriangleAlert aria-hidden="true" size={16} />
          {error}
        </div>
      )}

      <section className="summary-strip" aria-label="集群状态摘要">
        <SummaryItem label="集群总数" value={String(filteredClusters.length)} />
        <SummaryItem
          label="安全状态"
          value={`${total("ready_read_only")} 就绪 · ${total("read_only_degraded")} 降级 · ${total("rejected")} 拒绝`}
        />
        <SummaryItem label={m.oldest} value={summary.freshness} />
        <SummaryItem label="当前覆盖率" value={summary.coverage} />
        <SummaryItem
          label="MCP 协议"
          value={selectedCapability?.protocol_version ?? "未采集"}
        />
        <SummaryItem
          label="业务 Schema"
          value={selectedCapability?.schema_version ?? "未采集"}
        />
        <SummaryItem
          label="接入权限"
          value={
            selectedCapability?.mutation_supported === false
              ? "只读"
              : "未认证"
          }
          safe={selectedCapability?.mutation_supported === false}
        />
      </section>

      {visibleFleetHealth ? (
        <FleetHealthOverview report={visibleFleetHealth} />
      ) : (
        <section className="data-surface health-loading-surface">
          <div className="state-message">
            {fleetHealthError ?? "正在读取 Fleet 健康评分…"}
          </div>
        </section>
      )}

      <section className="data-surface cluster-surface">
        <div className="surface-heading">
          <div>
            <h2>只读集群</h2>
            <p>能力快照最多复用 30 秒；源观测时间和数据缺口保持可见。</p>
          </div>
          <span>{filteredClusters.length} 个结果</span>
        </div>
        {(capabilities.loading || capabilityError) && (
          <div className="state-message" role="status">
            {capabilities.loading ? "正在读取能力快照；过期数据不作为当前证据。" : capabilityError}
          </div>
        )}
        {loading && clusters.length === 0 ? (
          <div className="state-message">正在读取集群状态…</div>
        ) : filteredClusters.length === 0 ? (
          <div className="empty-state">
            <h3>暂无已接入集群</h3>
            <p>使用 Control Plane onboarding API 注册第一个只读 Connector。</p>
          </div>
        ) : (
          <div className="table-scroll">
            <table className="cluster-table">
              <thead>
                <tr>
                  <th>集群</th>
                  <th>环境</th>
                  <th>健康评分</th>
                  <th>活跃风险</th>
                  <th>{m.capacity}</th>
                  <th>数据质量</th>
                  <th>安全状态</th>
                  <th>MCP 协议</th>
                  <th>业务 Schema</th>
                  <th>变更能力</th>
                  <th>{m.oldest}</th>
                  <th>覆盖率</th>
                  <th>{m.gap}</th>
                  <th aria-label="查看详情" />
                </tr>
              </thead>
              <tbody>
                {filteredClusters.map((cluster) => {
                  const isSelected = cluster.id === selected?.id;
                  const current = capabilityMap[cluster.id];
                  const rowSummary = summarizeCapability(current, m);
                  const score = healthByCluster.get(cluster.id);
                  const health = score?.data_quality === "missing" ? undefined : score;
                  const capacity = capacities.get(cluster.id);
                  return (
                    <tr
                      aria-selected={isSelected}
                      className={isSelected ? "selected" : undefined}
                      key={cluster.id}
                    >
                      <td>
                        <button
                          className="cluster-name-button"
                          onClick={() => setSelectedId(cluster.id)}
                          type="button"
                        >
                          {isSelected ? (
                            <CircleDot
                              aria-hidden="true"
                              className="selection-icon selected"
                              size={16}
                            />
                          ) : (
                            <Circle
                              aria-hidden="true"
                              className="selection-icon"
                              size={16}
                            />
                          )}
                          <span>
                            <strong>{cluster.external_cluster_key}</strong>
                            <small>{cluster.tenant_id}</small>
                          </span>
                        </button>
                      </td>
                      <td>
                        {cluster.environment}
                        <small>{cluster.region}</small>
                      </td>
                      <td>
                        {health?.score ?? "—"}
                        <small>{health?.status ?? m.unknown}</small>
                      </td>
                      <td>
                        {health?.critical_incidents ?? m.unknown}
                        <small>
                          {health?.triggered_sli_ids?.length || health?.data_quality === "complete"
                            ? m.triggerCount(health.triggered_sli_ids?.length ?? 0)
                            : m.unknown}
                        </small>
                      </td>
                      <td className="fleet-capacity">
                        {capacity?.label ?? m.capacityUnknown}
                        {capacity?.reason && <small>{capacity.reason}</small>}
                        {capacity?.observedAt && (
                          <small>{m.sample} · {formatDateTime(capacity.observedAt)}</small>
                        )}
                      </td>
                      <td>
                        {dataQualityLabel(health?.data_quality)}
                        <small>
                          {health?.observed_at ? formatDateTime(health.observed_at) : m.noObservation}
                        </small>
                      </td>
                      <td>
                        <StatusBadge state={cluster.state} />
                      </td>
                      <td>{current?.protocol_version ?? "—"}</td>
                      <td>{current?.schema_version ?? "—"}</td>
                      <td>
                        {current?.mutation_supported === false ? (
                          <>
                            false
                            <small>不支持</small>
                          </>
                        ) : (
                          "—"
                        )}
                      </td>
                      <td>
                        {rowSummary.freshness}
                        {current && <small>观测于 {current.observed_at}</small>}
                      </td>
                      <td>{rowSummary.coverage}</td>
                      <td>{rowSummary.gap}</td>
                      <td>
                        <Button
                          aria-label={`查看 ${cluster.external_cluster_key}`}
                          onClick={() => setSelectedId(cluster.id)}
                          size="icon"
                          variant="ghost"
                        >
                          <ChevronRight size={16} />
                        </Button>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}

        {selected && (
          <div className="cluster-inspector">
            <Tabs defaultValue="detail">
              <TabsList>
                <TabsTrigger value="detail">集群详情</TabsTrigger>
                <TabsTrigger value="sources">数据源状态</TabsTrigger>
                <TabsTrigger value="digest">契约与摘要</TabsTrigger>
              </TabsList>
              <TabsContent value="detail">
                <div className="inspector-grid">
                  <Definition label="集群名称" value={selected.external_cluster_key} />
                  <Definition label="租户" value={selected.tenant_id} />
                  <Definition label="部署模式" value={selected.deployment_mode} />
                  <Definition label="RocketMQ" value={selected.rocketmq_version} />
                  <Definition label="Owner" value={selected.owner} />
                  <Definition
                    label="有效权限"
                    value={selected.effective_access_profile}
                  />
                </div>
              </TabsContent>
              <TabsContent value="sources">
                {selectedCapability?.data_sources.length ? (
                  <div className="source-table">
                    <div className="source-row source-header">
                      <span>数据源</span>
                      <span>可用性</span>
                      <span>新鲜度</span>
                      <span>说明</span>
                    </div>
                    {selectedCapability.data_sources.map((source) => (
                      <div className="source-row" key={source.id}>
                        <strong>{source.id}</strong>
                        <AvailabilityBadge availability={source.availability} />
                        <span>{sourceAge(source.freshness_ms, m)}</span>
                        <span>{sourceGap(source, m)}</span>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="state-message">
                    {capabilityError ?? "尚无数据源状态。"}
                  </div>
                )}
              </TabsContent>
              <TabsContent value="digest">
                <div className="digest-panel">
                  <Definition
                    label="Schema Digest"
                    value={selectedCapability?.digest ?? "未采集"}
                    mono
                  />
                  <Definition
                    label="Tool Surface"
                    value={
                      selectedCapability?.manifest?.tool_surface_digest ??
                      "未采集"
                    }
                    mono
                  />
                  <Definition
                    label="Resource Surface"
                    value={
                      selectedCapability?.manifest?.resource_surface_digest ??
                      "未采集"
                    }
                    mono
                  />
                  <Button
                    disabled={!selectedCapability?.digest}
                    onClick={() => {
                      if (selectedCapability?.digest) {
                        void navigator.clipboard.writeText(
                          selectedCapability.digest,
                        );
                      }
                    }}
                    size="sm"
                    variant="outline"
                  >
                    <Copy size={14} />
                    复制摘要
                  </Button>
                </div>
              </TabsContent>
            </Tabs>
            {selected.state === "ready_read_only" && (
              <div className="production-ready">
                <ShieldCheck aria-hidden="true" size={15} />
                只读就绪
              </div>
            )}
          </div>
        )}
      </section>
    </div>
  );
}

function FilterSelect({
  label,
  value,
  values,
  onChange,
}: {
  label: string;
  value: string;
  values: string[];
  onChange: (value: string) => void;
}) {
  return (
    <label className="operator-filter">
      <span>{label}</span>
      <Select value={value} onValueChange={onChange}>
        <SelectTrigger aria-label={`${label}筛选`}>
          <SelectValue placeholder={`全部${label}`} />
        </SelectTrigger>
        <SelectContent>
          <SelectItem value="all">全部{label}</SelectItem>
          {values.map((item) => (
            <SelectItem key={item} value={item}>
              {item}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </label>
  );
}

function SummaryItem({
  label,
  value,
  safe = false,
}: {
  label: string;
  value: string;
  safe?: boolean;
}) {
  return (
    <div className="summary-item">
      <span>{label}</span>
      <strong className={safe ? "safe-text" : undefined}>{value}</strong>
    </div>
  );
}

function Definition({
  label,
  value,
  mono = false,
}: {
  label: string;
  value: string;
  mono?: boolean;
}) {
  return (
    <div className="definition">
      <span>{label}</span>
      <strong className={mono ? "mono" : undefined}>{value}</strong>
    </div>
  );
}
