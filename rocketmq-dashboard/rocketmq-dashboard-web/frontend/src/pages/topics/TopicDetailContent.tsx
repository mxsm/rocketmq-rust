import { getFormatLocale, t } from '../../i18n';
import { Database, RefreshCw, SlidersHorizontal } from 'lucide-react';
import { useCallback, useEffect, useRef, useState, type KeyboardEvent } from 'react';
import { topicApi } from '../../api/topic_api';
import { userErrorMessage } from '../../api/client';
import AppDataTable, { type AppDataTableColumn } from '../../components/AppDataTable';
import ErrorState from '../../components/ErrorState';
import LoadingState from '../../components/LoadingState';
import MetricCard from '../../components/MetricCard';
import StatusBadge from '../../components/StatusBadge';
import { Button } from '../../components/ui/Button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue
} from '../../components/ui/Select';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/Tabs';
import type {
  TopicConfigView,
  TopicConsumersView,
  TopicInfo,
  TopicRouteInfo,
  TopicStatsInfo
} from '../../types/topic';
import { getTopicPermissionLabel } from './topic-model';

export type TopicDetailTab = 'overview' | 'routes' | 'consumers' | 'configuration';

interface TopicDetailContentProps {
  topicName: string;
  topic?: TopicInfo;
  initialTab?: TopicDetailTab;
  resourceRevisions?: TopicDetailResourceRevisions;
  onEdit?: (config: TopicConfigView) => void;
  onReset?: (consumerGroup: string) => void;
  onSkip?: (consumerGroup: string) => void;
}

export interface TopicDetailResourceRevisions {
  stats?: number;
  route?: number;
  consumers?: number;
  config?: number;
}

interface ResourceState<T> {
  topicName: string;
  data: T | null;
  loading: boolean;
  error: string | null;
}

interface SelectedBrokerState {
  topicName: string;
  brokerName?: string;
}

const emptyResource = <T,>(topicName: string, data: T | null = null): ResourceState<T> => ({
  topicName,
  data,
  loading: false,
  error: null
});

const errorMessage = (error: unknown) => userErrorMessage(error, t('Unable to load topic details.'));
const EMPTY_REVISIONS: TopicDetailResourceRevisions = {};
const TAB_LABELS: Record<TopicDetailTab, string> = {
  get overview() { return t('Overview'); },
  get routes() { return t('Routes and status'); },
  get consumers() { return t('Consumers'); },
  get configuration() { return t('Configuration'); }
};

export default function TopicDetailContent({
  topicName,
  topic,
  initialTab = 'overview',
  resourceRevisions = EMPTY_REVISIONS,
  onEdit,
  onReset,
  onSkip
}: TopicDetailContentProps) {
  const providedTopic = topic?.topic === topicName ? topic : null;
  const [tabState, setTabState] = useState<{ topicName: string; tab: TopicDetailTab }>({
    topicName,
    tab: initialTab
  });
  const [identityState, setIdentityState] = useState<ResourceState<TopicInfo>>(
    emptyResource(topicName, providedTopic)
  );
  const [statsState, setStatsState] = useState<ResourceState<TopicStatsInfo>>(
    emptyResource(topicName)
  );
  const [routeState, setRouteState] = useState<ResourceState<TopicRouteInfo>>(
    emptyResource(topicName)
  );
  const [consumersState, setConsumersState] = useState<ResourceState<TopicConsumersView>>(
    emptyResource(topicName)
  );
  const [configState, setConfigState] = useState<ResourceState<TopicConfigView>>(
    emptyResource(topicName)
  );
  const [selectedBrokerState, setSelectedBrokerState] = useState<SelectedBrokerState>({ topicName });

  const topicNameRef = useRef(topicName);
  const stateTopicRef = useRef(topicName);
  const identityRequestRef = useRef(0);
  const statsRequestRef = useRef(0);
  const routeRequestRef = useRef(0);
  const consumersRequestRef = useRef(0);
  const configRequestRef = useRef(0);
  const identityPendingRef = useRef(new Map<string, number>());
  const statsPendingRef = useRef(new Map<string, number>());
  const routePendingRef = useRef(new Map<string, number>());
  const consumersPendingRef = useRef(new Map<string, number>());
  const configPendingRef = useRef(new Map<string, number>());
  const resourceRevisionsRef = useRef({ topicName, revisions: resourceRevisions });
  const selectedTabClickRef = useRef<TopicDetailTab | null>(null);
  topicNameRef.current = topicName;

  const activeTab = tabState.topicName === topicName ? tabState.tab : initialTab;
  const identity = identityState.topicName === topicName ? identityState : emptyResource<TopicInfo>(topicName);
  const stats = statsState.topicName === topicName ? statsState : emptyResource<TopicStatsInfo>(topicName);
  const route = routeState.topicName === topicName ? routeState : emptyResource<TopicRouteInfo>(topicName);
  const consumers = consumersState.topicName === topicName
    ? consumersState
    : emptyResource<TopicConsumersView>(topicName);
  const config = configState.topicName === topicName ? configState : emptyResource<TopicConfigView>(topicName);
  const selectedBroker = selectedBrokerState.topicName === topicName
    ? selectedBrokerState.brokerName
    : undefined;
  const topicInfo = identity.data ?? providedTopic;

  useEffect(() => {
    if (stateTopicRef.current === topicName) return;
    stateTopicRef.current = topicName;
    identityRequestRef.current += 1;
    statsRequestRef.current += 1;
    routeRequestRef.current += 1;
    consumersRequestRef.current += 1;
    configRequestRef.current += 1;
    identityPendingRef.current.clear();
    statsPendingRef.current.clear();
    routePendingRef.current.clear();
    consumersPendingRef.current.clear();
    configPendingRef.current.clear();
    setTabState({ topicName, tab: initialTab });
    setIdentityState(emptyResource(topicName, providedTopic));
    setStatsState(emptyResource(topicName));
    setRouteState(emptyResource(topicName));
    setConsumersState(emptyResource(topicName));
    setConfigState(emptyResource(topicName));
    setSelectedBrokerState({ topicName });
  }, [initialTab, providedTopic, topicName]);

  useEffect(() => {
    if (!providedTopic) return;
    setIdentityState((current) => current.topicName === topicName && current.data === providedTopic
      ? current
      : emptyResource(topicName, providedTopic));
  }, [providedTopic, topicName]);

  const loadIdentity = useCallback(async (force = false) => {
    const requestTopic = topicName;
    const requestKey = requestTopic;
    if (!force && identityPendingRef.current.has(requestKey)) return;
    const requestId = ++identityRequestRef.current;
    identityPendingRef.current.set(requestKey, requestId);
    setIdentityState((current) => ({
      topicName: requestTopic,
      data: current.topicName === requestTopic ? current.data : null,
      loading: true,
      error: null
    }));
    try {
      const nextTopic = await topicApi.get(requestTopic);
      if (requestId !== identityRequestRef.current || topicNameRef.current !== requestTopic) return;
      setIdentityState({ topicName: requestTopic, data: nextTopic, loading: false, error: null });
    } catch (requestError) {
      if (requestId !== identityRequestRef.current || topicNameRef.current !== requestTopic) return;
      setIdentityState((current) => ({
        topicName: requestTopic,
        data: current.topicName === requestTopic ? current.data : null,
        loading: false,
        get error() { return errorMessage(requestError); }
      }));
    } finally {
      if (identityPendingRef.current.get(requestKey) === requestId) {
        identityPendingRef.current.delete(requestKey);
      }
    }
  }, [topicName]);

  const loadStats = useCallback(async (force = false) => {
    const requestTopic = topicName;
    const requestKey = requestTopic;
    if (!force && statsPendingRef.current.has(requestKey)) return;
    const requestId = ++statsRequestRef.current;
    statsPendingRef.current.set(requestKey, requestId);
    setStatsState((current) => ({
      topicName: requestTopic,
      data: current.topicName === requestTopic ? current.data : null,
      loading: true,
      error: null
    }));
    try {
      const nextStats = await topicApi.stats(requestTopic);
      if (requestId !== statsRequestRef.current || topicNameRef.current !== requestTopic) return;
      setStatsState({ topicName: requestTopic, data: nextStats, loading: false, error: null });
    } catch (requestError) {
      if (requestId !== statsRequestRef.current || topicNameRef.current !== requestTopic) return;
      setStatsState((current) => ({
        topicName: requestTopic,
        data: current.topicName === requestTopic ? current.data : null,
        loading: false,
        get error() { return errorMessage(requestError); }
      }));
    } finally {
      if (statsPendingRef.current.get(requestKey) === requestId) statsPendingRef.current.delete(requestKey);
    }
  }, [topicName]);

  const loadRoute = useCallback(async (force = false) => {
    const requestTopic = topicName;
    const requestKey = requestTopic;
    if (!force && routePendingRef.current.has(requestKey)) return;
    const requestId = ++routeRequestRef.current;
    routePendingRef.current.set(requestKey, requestId);
    setRouteState((current) => ({
      topicName: requestTopic,
      data: current.topicName === requestTopic ? current.data : null,
      loading: true,
      error: null
    }));
    try {
      const nextRoute = await topicApi.route(requestTopic);
      if (requestId !== routeRequestRef.current || topicNameRef.current !== requestTopic) return;
      setRouteState({ topicName: requestTopic, data: nextRoute, loading: false, error: null });
    } catch (requestError) {
      if (requestId !== routeRequestRef.current || topicNameRef.current !== requestTopic) return;
      setRouteState((current) => ({
        topicName: requestTopic,
        data: current.topicName === requestTopic ? current.data : null,
        loading: false,
        get error() { return errorMessage(requestError); }
      }));
    } finally {
      if (routePendingRef.current.get(requestKey) === requestId) routePendingRef.current.delete(requestKey);
    }
  }, [topicName]);

  const loadConsumers = useCallback(async (force = false) => {
    const requestTopic = topicName;
    const requestKey = requestTopic;
    if (!force && consumersPendingRef.current.has(requestKey)) return;
    const requestId = ++consumersRequestRef.current;
    consumersPendingRef.current.set(requestKey, requestId);
    setConsumersState((current) => ({
      topicName: requestTopic,
      data: current.topicName === requestTopic ? current.data : null,
      loading: true,
      error: null
    }));
    try {
      const nextConsumers = await topicApi.consumers(requestTopic);
      if (requestId !== consumersRequestRef.current || topicNameRef.current !== requestTopic) return;
      setConsumersState({ topicName: requestTopic, data: nextConsumers, loading: false, error: null });
    } catch (requestError) {
      if (requestId !== consumersRequestRef.current || topicNameRef.current !== requestTopic) return;
      setConsumersState((current) => ({
        topicName: requestTopic,
        data: current.topicName === requestTopic ? current.data : null,
        loading: false,
        get error() { return errorMessage(requestError); }
      }));
    } finally {
      if (consumersPendingRef.current.get(requestKey) === requestId) consumersPendingRef.current.delete(requestKey);
    }
  }, [topicName]);

  const loadConfig = useCallback(async (brokerName?: string, force = false) => {
    const requestTopic = topicName;
    const requestKey = `${requestTopic}:${brokerName ?? ''}`;
    if (!force && configPendingRef.current.get(requestKey) === configRequestRef.current) return;
    const requestId = ++configRequestRef.current;
    configPendingRef.current.set(requestKey, requestId);
    if (brokerName) setSelectedBrokerState({ topicName: requestTopic, brokerName });
    setConfigState((current) => ({
      topicName: requestTopic,
      data: current.topicName === requestTopic ? current.data : null,
      loading: true,
      error: null
    }));
    try {
      const nextConfig = brokerName
        ? await topicApi.config(requestTopic, brokerName)
        : await topicApi.config(requestTopic);
      if (requestId !== configRequestRef.current || topicNameRef.current !== requestTopic) return;
      setConfigState({ topicName: requestTopic, data: nextConfig, loading: false, error: null });
      setSelectedBrokerState({ topicName: requestTopic, brokerName: nextConfig.brokerName });
    } catch (requestError) {
      if (requestId !== configRequestRef.current || topicNameRef.current !== requestTopic) return;
      setConfigState((current) => ({
        topicName: requestTopic,
        data: current.topicName === requestTopic ? current.data : null,
        loading: false,
        get error() { return errorMessage(requestError); }
      }));
    } finally {
      if (configPendingRef.current.get(requestKey) === requestId) configPendingRef.current.delete(requestKey);
    }
  }, [topicName]);

  const refreshTab = useCallback((tab: TopicDetailTab) => {
    switch (tab) {
      case 'overview':
        void loadIdentity(true);
        void loadStats(true);
        break;
      case 'routes':
        void loadRoute(true);
        void loadStats(true);
        break;
      case 'consumers':
        void loadConsumers(true);
        break;
      case 'configuration':
        void loadConfig(selectedBroker, true);
        break;
    }
  }, [loadConfig, loadConsumers, loadIdentity, loadRoute, loadStats, selectedBroker]);

  useEffect(() => {
    const previous = resourceRevisionsRef.current;
    resourceRevisionsRef.current = { topicName, revisions: resourceRevisions };
    if (previous.topicName !== topicName) return;

    if (previous.revisions.stats !== resourceRevisions.stats) void loadStats(true);
    if (previous.revisions.route !== resourceRevisions.route) void loadRoute(true);
    if (previous.revisions.consumers !== resourceRevisions.consumers) void loadConsumers(true);
    if (previous.revisions.config !== resourceRevisions.config) void loadConfig(selectedBroker, true);
  }, [loadConfig, loadConsumers, loadRoute, loadStats, resourceRevisions, selectedBroker, topicName]);

  useEffect(() => {
    if (!providedTopic && !identity.data && !identity.loading && !identity.error) void loadIdentity();
  }, [identity.data, identity.error, identity.loading, loadIdentity, providedTopic]);

  useEffect(() => {
    if ((activeTab === 'overview' || activeTab === 'routes')
      && !stats.data && !stats.loading && !stats.error) void loadStats();
    if (activeTab === 'routes' && !route.data && !route.loading && !route.error) void loadRoute();
    if (activeTab === 'consumers'
      && !consumers.data && !consumers.loading && !consumers.error) void loadConsumers();
    if (activeTab === 'configuration'
      && !config.data && !config.loading && !config.error) void loadConfig();
  }, [
    activeTab,
    config.data,
    config.error,
    config.loading,
    consumers.data,
    consumers.error,
    consumers.loading,
    loadConfig,
    loadConsumers,
    loadRoute,
    loadStats,
    route.data,
    route.error,
    route.loading,
    stats.data,
    stats.error,
    stats.loading
  ]);

  const routeColumns: AppDataTableColumn<TopicRouteInfo['queues'][number]>[] = [
    { id: 'broker', header: 'Broker', cell: (queue) => queue.brokerName },
    { id: 'read', header: t('Read queues'), align: 'right', cell: (queue) => queue.readQueueNums },
    { id: 'write', header: t('Write queues'), align: 'right', cell: (queue) => queue.writeQueueNums },
    { id: 'permission', header: t('Permission'), cell: (queue) => <code>{getTopicPermissionLabel(queue.perm)}</code> }
  ];

  const offsetColumns: AppDataTableColumn<TopicStatsInfo['offsets'][number]>[] = [
    { id: 'broker', header: 'Broker', cell: (offset) => offset.brokerName },
    { id: 'queue', header: t('Queue'), align: 'right', cell: (offset) => offset.queueId },
    { id: 'minimum', header: t('Minimum offset'), align: 'right', cell: (offset) => offset.minOffset },
    { id: 'maximum', header: t('Maximum offset'), align: 'right', cell: (offset) => offset.maxOffset },
    {
      id: 'messages',
      header: t('Messages'),
      align: 'right',
      cell: (offset) => Math.max(0, offset.maxOffset - offset.minOffset)
    },
    {
      id: 'updated',
      header: t('Last update'),
      cell: (offset) => new Date(offset.lastUpdateTimestamp).toLocaleString(getFormatLocale())
    }
  ];

  const consumersColumns: AppDataTableColumn<TopicConsumersView['items'][number]>[] = [
    { id: 'group', header: t('Consumer group'), cell: (consumer) => <code>{consumer.consumerGroup}</code> },
    { id: 'total', header: t('Total backlog'), align: 'right', cell: (consumer) => consumer.totalDiff },
    { id: 'inflight', header: t('Inflight'), align: 'right', cell: (consumer) => consumer.inflightDiff },
    { id: 'tps', header: t('Consume TPS'), align: 'right', cell: (consumer) => consumer.consumeTps },
    ...(!topicInfo?.systemTopic && (onReset || onSkip) ? [{
      id: 'actions',
      header: t('Actions'),
      cell: (consumer: TopicConsumersView['items'][number]) => (
        <div className="query-actions">
          {onReset ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              aria-label={t('Reset {consumerGroup}', { consumerGroup: consumer.consumerGroup })}
              onClick={() => onReset(consumer.consumerGroup)}
            >{t('Reset')}</Button>
          ) : null}
          {onSkip ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              aria-label={t('Skip {consumerGroup}', { consumerGroup: consumer.consumerGroup })}
              onClick={() => onSkip(consumer.consumerGroup)}
            >{t('Skip')}</Button>
          ) : null}
        </div>
      )
    }] satisfies AppDataTableColumn<TopicConsumersView['items'][number]>[] : [])
  ];

  if (!topicInfo && (identity.loading || !identity.error)) {
    return <LoadingState label={t('Loading topic identity')} />;
  }
  if (!topicInfo && identity.error) {
    return <ErrorState message={identity.error} onRetry={() => void loadIdentity()} retryLabel={t('Retry topic identity')} />;
  }

  const configBrokerOptions = config.data
    ? Array.from(new Set([config.data.brokerName, ...config.data.brokerNameList].filter(Boolean)))
    : [];
  const mutationAllowed = !topicInfo?.systemTopic;
  const activeTabLoading = activeTab === 'overview'
    ? identity.loading || stats.loading
    : activeTab === 'routes'
      ? route.loading || stats.loading
      : activeTab === 'consumers'
        ? consumers.loading
        : config.loading;
  const activeTabError = activeTab === 'overview'
    ? identity.error || stats.error
    : activeTab === 'routes'
      ? route.error || stats.error
      : activeTab === 'consumers'
        ? consumers.error
        : config.error;
  const activeTabLabel = TAB_LABELS[activeTab];

  const handleTabChange = (value: string) => {
    const nextTab = value as TopicDetailTab;
    setTabState({ topicName, tab: nextTab });
    refreshTab(nextTab);
  };

  const prepareTabClick = (tab: TopicDetailTab) => {
    selectedTabClickRef.current = tab === activeTab ? tab : null;
  };

  const finishTabClick = (tab: TopicDetailTab) => {
    if (selectedTabClickRef.current === tab) refreshTab(tab);
    selectedTabClickRef.current = null;
  };

  const handleSelectedTabKeyDown = (event: KeyboardEvent, tab: TopicDetailTab) => {
    if (!event.repeat && tab === activeTab && (event.key === 'Enter' || event.key === ' ')) {
      refreshTab(tab);
    }
  };

  return (
    <div className="entity-detail-content topic-detail-content">
      <Tabs
        className="topic-detail-tabs"
        value={activeTab}
        onValueChange={handleTabChange}
      >
        <div className="topic-detail-tab-bar">
          <TabsList aria-label={t('Topic detail sections')}>
            <TabsTrigger
              value="overview"
              onPointerDownCapture={() => prepareTabClick('overview')}
              onClick={() => finishTabClick('overview')}
              onKeyDown={(event) => handleSelectedTabKeyDown(event, 'overview')}
            >{t('Overview')}</TabsTrigger>
            <TabsTrigger
              value="routes"
              onPointerDownCapture={() => prepareTabClick('routes')}
              onClick={() => finishTabClick('routes')}
              onKeyDown={(event) => handleSelectedTabKeyDown(event, 'routes')}
            >{t('Routes and status')}</TabsTrigger>
            <TabsTrigger
              value="consumers"
              onPointerDownCapture={() => prepareTabClick('consumers')}
              onClick={() => finishTabClick('consumers')}
              onKeyDown={(event) => handleSelectedTabKeyDown(event, 'consumers')}
            >{t('Consumers')}</TabsTrigger>
            <TabsTrigger
              value="configuration"
              onPointerDownCapture={() => prepareTabClick('configuration')}
              onClick={() => finishTabClick('configuration')}
              onKeyDown={(event) => handleSelectedTabKeyDown(event, 'configuration')}
            >{t('Configuration')}</TabsTrigger>
          </TabsList>
          <div className="topic-detail-refresh-control">
            <span
              className={activeTabError ? 'topic-detail-refresh-error' : undefined}
              title={activeTabError ?? undefined}
              aria-live="polite"
            >
              {activeTabError ? t('Refresh failed') : t('{activeTabLabel} data', { activeTabLabel })}
            </span>
            <Button
              type="button"
              variant="outline"
              size="sm"
              loading={activeTabLoading}
              aria-label={activeTabLoading ? t('Refreshing {activeTabLabel}', { activeTabLabel }) : t('Refresh {activeTabLabel}', { activeTabLabel })}
              onClick={() => refreshTab(activeTab)}
            >
              {!activeTabLoading ? <RefreshCw size={15} aria-hidden="true" /> : null}
              {activeTabLoading ? t('Refreshing') : t('Refresh')}
            </Button>
          </div>
        </div>

        <TabsContent value="overview">
          <div className="entity-identity-grid" data-surface="panel">
            <IdentityItem label={t('Topic')} value={topicName} mono />
            <IdentityItem label={t('Broker scope')} value={topicInfo?.brokerName || t('All brokers')} />
            <IdentityItem label={t('Category')} value={topicInfo?.category || t('Unknown')} status />
            <IdentityItem label={t('Message type')} value={topicInfo?.messageType || t('Unknown')} />
            <IdentityItem label={t('Permission')} value={getTopicPermissionLabel(topicInfo?.perm ?? 0)} mono />
            <IdentityItem label={t('Ordered')} value={topicInfo?.order ? t('Yes') : t('No')} />
          </div>
          {stats.loading && !stats.data ? <LoadingState label={t('Loading topic overview')} /> : null}
          {!stats.loading && stats.error && !stats.data ? (
            <ErrorState message={stats.error} onRetry={() => void loadStats()} retryLabel={t('Retry stats')} />
          ) : null}
          {stats.data ? (
            <div className="metric-grid entity-detail-metrics">
              <MetricCard label={t('Queue entries')} value={stats.data.queueCount} icon={<Database size={17} />} />
              <MetricCard label={t('Messages')} value={stats.data.totalMessageCount} icon={<Database size={17} />} accent="blue" />
              <MetricCard label={t('Minimum offset')} value={stats.data.totalMinOffset} icon={<SlidersHorizontal size={17} />} accent="pink" />
              <MetricCard label={t('Maximum offset')} value={stats.data.totalMaxOffset} icon={<SlidersHorizontal size={17} />} accent="cyan" />
            </div>
          ) : null}
        </TabsContent>

        <TabsContent value="routes">
          <section className="entity-detail-section">
            <div className="entity-detail-heading">
              <div><h3>{t('Route queues')}</h3><p>{t('Broker queue allocation reported by the route API.')}</p></div>
              {route.data ? <StatusBadge status={t('{count} brokers', { count: route.data.brokers.length })} tone="info" /> : null}
            </div>
            <AppDataTable
              ariaLabel={t('Topic routes')}
              rows={route.data?.queues ?? []}
              columns={routeColumns}
              getRowId={(queue) => queue.brokerName}
              page={1}
              pageSize={Math.max(route.data?.queues.length ?? 0, 1)}
              total={route.data?.queues.length ?? 0}
              onPageChange={() => undefined}
              loading={route.loading && !route.data}
              error={route.data ? null : route.error}
              onRetry={() => void loadRoute()}
              retryLabel={t('Retry routes')}
              emptyTitle={t('No route queues')}
            />
          </section>

          <section className="entity-detail-section">
            <div className="entity-detail-heading">
              <div><h3>{t('Queue offsets')}</h3><p>{t('Per-queue status and message counts reported by the stats API.')}</p></div>
              {stats.data ? <StatusBadge status={t('{count} queues', { count: stats.data.offsets.length })} tone="info" /> : null}
            </div>
            <AppDataTable
              ariaLabel={t('Topic queue offsets')}
              rows={stats.data?.offsets ?? []}
              columns={offsetColumns}
              getRowId={(offset) => `${offset.brokerName}:${offset.queueId}`}
              page={1}
              pageSize={Math.max(stats.data?.offsets.length ?? 0, 1)}
              total={stats.data?.offsets.length ?? 0}
              onPageChange={() => undefined}
              loading={stats.loading && !stats.data}
              error={stats.data ? null : stats.error}
              onRetry={() => void loadStats()}
              retryLabel={t('Retry status')}
              emptyTitle={t('No queue offsets')}
            />
          </section>
        </TabsContent>

        <TabsContent value="consumers">
          <section className="entity-detail-section">
            <div className="entity-detail-heading">
              <div><h3>{t('Topic consumers')}</h3><p>{t('Backlog and throughput for each subscribed consumer group.')}</p></div>
              {consumers.data ? <StatusBadge status={t('{count} groups', { count: consumers.data.items.length })} tone="info" /> : null}
            </div>
            <AppDataTable
              ariaLabel={t('Topic consumers')}
              rows={consumers.data?.items ?? []}
              columns={consumersColumns}
              getRowId={(consumer) => consumer.consumerGroup}
              page={1}
              pageSize={Math.max(consumers.data?.items.length ?? 0, 1)}
              total={consumers.data?.items.length ?? 0}
              onPageChange={() => undefined}
              loading={consumers.loading && !consumers.data}
              error={consumers.data ? null : consumers.error}
              onRetry={() => void loadConsumers()}
              retryLabel={t('Retry consumers')}
              emptyTitle={t('No consumers')}
              emptyDetail={t('No consumer groups currently subscribe to this topic.')}
            />
          </section>
        </TabsContent>

        <TabsContent value="configuration">
          <section className="entity-detail-section">
            <div className="entity-detail-heading">
              <div><h3>{t('Topic configuration')}</h3><p>{t('Effective broker-backed values and target metadata.')}</p></div>
              {config.data ? (
                <div className="query-actions">
                  {configBrokerOptions.length > 0 ? (
                    <div className="native-filter-field">
                      <span>Broker</span>
                      <Select
                        value={selectedBroker ?? config.data.brokerName}
                        onValueChange={(brokerName) => void loadConfig(brokerName)}
                      >
                        <SelectTrigger aria-label={t('Configuration broker')}><SelectValue /></SelectTrigger>
                        <SelectContent>
                          {configBrokerOptions.map((brokerName) => (
                            <SelectItem key={brokerName} value={brokerName}>{brokerName}</SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  ) : null}
                  {mutationAllowed && onEdit && !config.loading && !config.error ? (
                    <Button type="button" size="sm" onClick={() => onEdit(config.data!)}>{t('Edit topic')}</Button>
                  ) : null}
                </div>
              ) : null}
            </div>

            {config.loading && !config.data ? <LoadingState label={t('Loading topic configuration')} /> : null}
            {!config.loading && config.error && !config.data ? (
              <ErrorState
                message={config.error}
                onRetry={() => void loadConfig(selectedBroker)}
                retryLabel={t('Retry configuration')}
              />
            ) : null}
            {config.data ? (
              <>
                {config.data.inconsistentFields.length > 0 ? (
                  <div className="state-block state-block-error" role="alert">
                    <span>{t('Brokers disagree on:')} <strong>{config.data.inconsistentFields.join(', ')}</strong>
                    </span>
                  </div>
                ) : null}
                <div className="entity-identity-grid" data-surface="panel">
                  <IdentityItem label={t('Topic')} value={config.data.topicName} mono />
                  <IdentityItem label={t('Effective broker')} value={config.data.brokerName} />
                  <IdentityItem label={t('Cluster')} value={config.data.clusterName || t('Unknown')} />
                  <IdentityItem label={t('Read queues')} value={String(config.data.readQueueNums)} />
                  <IdentityItem label={t('Write queues')} value={String(config.data.writeQueueNums)} />
                  <IdentityItem label={t('Permission')} value={getTopicPermissionLabel(config.data.perm)} mono />
                  <IdentityItem label={t('Message type')} value={config.data.messageType} />
                  <IdentityItem label={t('Ordered')} value={config.data.order ? t('Yes') : t('No')} />
                  <IdentityItem label={t('Broker targets')} value={config.data.brokerNameList.join(', ') || t('None')} />
                  <IdentityItem label={t('Cluster targets')} value={config.data.clusterNameList.join(', ') || t('None')} />
                </div>
                <section className="entity-detail-section">
                  <div className="entity-detail-heading">
                    <div><h3>{t('Attributes')}</h3><p>{t('Broker-reported topic attributes.')}</p></div>
                  </div>
                  {Object.keys(config.data.attributes).length > 0 ? (
                    <div className="entity-identity-grid" data-surface="panel">
                      {Object.entries(config.data.attributes).map(([name, value]) => (
                        <IdentityItem key={name} label={name} value={value} mono />
                      ))}
                    </div>
                  ) : (
                    <div className="state-block"><span>{t('No topic attributes')}</span></div>
                  )}
                </section>
              </>
            ) : null}
          </section>
        </TabsContent>
      </Tabs>
    </div>
  );
}

function IdentityItem({
  label,
  value,
  mono = false,
  status = false
}: {
  label: string;
  value: string;
  mono?: boolean;
  status?: boolean;
}) {
  return (
    <div className="entity-identity-item">
      <span>{label}</span>
      {status
        ? <StatusBadge status={value} tone="info" />
        : <strong className={mono ? 'mono' : undefined}>{value}</strong>}
    </div>
  );
}
