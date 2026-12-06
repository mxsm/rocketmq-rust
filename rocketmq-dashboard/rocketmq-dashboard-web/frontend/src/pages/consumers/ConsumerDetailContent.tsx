import { getFormatLocale, t, useFeedback } from '../../i18n';
import { ListChecks, Network, RadioTower, RotateCcw, Settings2, Users } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { consumerApi } from '../../api/consumer_api';
import { userErrorMessage } from '../../api/client';
import AppDataTable, { type AppDataTableColumn } from '../../components/AppDataTable';
import ErrorState from '../../components/ErrorState';
import LoadingState from '../../components/LoadingState';
import MetricCard from '../../components/MetricCard';
import RefreshButton from '../../components/RefreshButton';
import StatusBadge from '../../components/StatusBadge';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogTitle
} from '../../components/ui/AlertDialog';
import { Button } from '../../components/ui/Button';
import { Input } from '../../components/ui/Input';
import { Label } from '../../components/ui/Label';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/Tabs';
import { parseLocalDateTime } from '../../components/TopicResetOffsetDialog';
import type {
  ConsumerConfigView,
  ConsumerConfigTarget,
  ConsumerConfigValue,
  ConsumerConnectionItem,
  ConsumerConnectionView,
  ConsumerProgressQueue,
  ConsumerProgressView,
  ConsumerSubscriptionItem,
  ConsumerSummaryView
} from '../../types/consumer';
import { useConsumerQueryScope } from './ConsumerQueryScopeProvider';
import { normalizeConsumerValue } from './consumer-model';

interface ConsumerDetailContentProps {
  group: string;
  initialTab?: 'overview' | 'clients' | 'progress' | 'config' | 'reset';
}

const connectionColumns: AppDataTableColumn<ConsumerConnectionItem>[] = [
  { id: 'clientId', get header() { return t('Client ID'); }, cell: (row) => row.clientId },
  { id: 'clientAddr', get header() { return t('Address'); }, cell: (row) => row.clientAddr },
  { id: 'language', get header() { return t('Language'); }, cell: (row) => row.language },
  { id: 'version', get header() { return t('Version'); }, cell: (row) => row.versionDesc || String(row.version) }
];

const subscriptionColumns: AppDataTableColumn<ConsumerSubscriptionItem>[] = [
  { id: 'topic', get header() { return t('Topic'); }, cell: (row) => row.topic },
  { id: 'expression', get header() { return t('Expression'); }, cell: (row) => row.subString },
  { id: 'type', get header() { return t('Type'); }, cell: (row) => row.expressionType },
  { id: 'tags', get header() { return t('Tags'); }, cell: (row) => row.tagsSet.join(', ') },
  { id: 'version', get header() { return t('Version'); }, cell: (row) => row.subVersion }
];

const queueColumns: AppDataTableColumn<ConsumerProgressQueue>[] = [
  { id: 'broker', header: 'Broker', width: '150px', cell: (row) => row.brokerName },
  { id: 'queue', get header() { return t('Queue'); }, width: '80px', cell: (row) => row.queueId },
  { id: 'brokerOffset', get header() { return t('Broker offset'); }, width: '130px', cell: (row) => row.brokerOffset },
  { id: 'consumerOffset', get header() { return t('Consumer offset'); }, width: '140px', cell: (row) => row.consumerOffset },
  { id: 'client', get header() { return t('Client'); }, width: '180px', cell: (row) => <span title={row.clientInfo}>{row.clientInfo || '-'}</span> },
  {
    id: 'lag',
    get header() { return t('Lag'); },
    width: '100px',
    cell: (row) => <StatusBadge status={String(row.diffTotal)} tone={row.diffTotal > 0 ? 'warning' : 'success'} />
  },
  { id: 'lastConsume', get header() { return t('Last consume time'); }, width: '180px', cell: (row) => formatTimestamp(row.lastTimestamp) }
];

export default function ConsumerDetailContent({
  group,
  initialTab = 'overview'
}: ConsumerDetailContentProps) {
  const { scope, revision } = useConsumerQueryScope();
  const scopeKey = `${scope.mode}:${scope.proxyAddress ?? ''}`;
  const identityKey = `${group}|${scopeKey}`;
  const [activeTab, setActiveTab] = useState(initialTab);
  const [summary, setSummary] = useState<ConsumerSummaryView | null>(null);
  const [progress, setProgress] = useState<ConsumerProgressView | null>(null);
  const [connections, setConnections] = useState<ConsumerConnectionView | null>(null);
  const [config, setConfig] = useState<ConsumerConfigView | null>(null);
  const [clientsLoading, setClientsLoading] = useState(false);
  const [configLoading, setConfigLoading] = useState(false);
  const [clientsError, setClientsError] = useFeedback<string | null>(null);
  const [configError, setConfigError] = useFeedback<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useFeedback<string | null>(null);
  const [notice, setNotice] = useFeedback<string | null>(null);
  const [resetTopic, setResetTopic] = useState('');
  const [resetTime, setResetTime] = useState('');
  const [forceReset, setForceReset] = useState(false);
  const [validationError, setValidationError] = useFeedback<string | null>(null);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [resetting, setResetting] = useState(false);
  const requestToken = useRef(0);
  const clientsRequestToken = useRef(0);
  const configRequestToken = useRef(0);
  const resetOperationToken = useRef(0);
  const currentGroupRef = useRef(group);

  const load = async () => {
    const token = ++requestToken.current;
    setLoading(true);
    setError(null);
    try {
      const [nextSummary, nextProgress] = await Promise.all([
        consumerApi.summary(group, scope),
        consumerApi.progress(group, scope)
      ]);
      if (token !== requestToken.current) return;
      setSummary(nextSummary);
      setProgress(nextProgress);
      setResetTopic((current) => current || nextProgress.topics[0]?.topic || '');
    } catch (requestError) {
      if (token === requestToken.current) {
        setError(() => userErrorMessage(requestError, t('Unable to load the consumer workspace.')));
      }
    } finally {
      if (token === requestToken.current) setLoading(false);
    }
  };

  const loadClients = async () => {
    const token = ++clientsRequestToken.current;
    const ownerIdentity = identityKey;
    setClientsLoading(true);
    setClientsError(null);
    try {
      const nextConnections = await consumerApi.connections(group, scope);
      if (token === clientsRequestToken.current && ownerIdentity === `${currentGroupRef.current}|${scopeKey}`) {
        setConnections(nextConnections);
      }
    } catch (requestError) {
      if (token === clientsRequestToken.current && ownerIdentity === `${currentGroupRef.current}|${scopeKey}`) {
        setClientsError(() => userErrorMessage(requestError, t('Unable to load consumer clients.')));
      }
    } finally {
      if (token === clientsRequestToken.current && ownerIdentity === `${currentGroupRef.current}|${scopeKey}`) {
        setClientsLoading(false);
      }
    }
  };

  const loadConfig = async () => {
    const token = ++configRequestToken.current;
    setConfigLoading(true);
    setConfigError(null);
    try {
      const nextConfig = await consumerApi.config(group, scope);
      if (token !== configRequestToken.current) return;
      setConfig(nextConfig);
    } catch (requestError) {
      if (token === configRequestToken.current) {
        setConfigError(() => userErrorMessage(requestError, t('Unable to load consumer configuration.')));
      }
    } finally {
      if (token === configRequestToken.current) setConfigLoading(false);
    }
  };

  useEffect(() => {
    currentGroupRef.current = group;
    resetOperationToken.current += 1;
    setActiveTab(initialTab);
    setSummary(null);
    setProgress(null);
    setConnections(null);
    setConfig(null);
    setClientsError(null);
    setConfigError(null);
    setResetTopic('');
    setResetTime('');
    setValidationError(null);
    setNotice(null);
    setConfirmOpen(false);
    setResetting(false);
    void load();
    return () => {
      requestToken.current += 1;
      clientsRequestToken.current += 1;
      configRequestToken.current += 1;
      resetOperationToken.current += 1;
    };
  }, [group, initialTab, scope.mode, scope.proxyAddress, revision]);

  useEffect(() => {
    if (activeTab === 'clients' && !connections) void loadClients();
    if (activeTab === 'config' && !config) void loadConfig();
  }, [activeTab, connections, config, group, scope.mode, scope.proxyAddress]);

  const topics = progress?.topics ?? [];
  const topicOptions = useMemo(() => topics.map((topic) => topic.topic), [topics]);
  const refreshing = activeTab === 'clients' ? clientsLoading : activeTab === 'config' ? configLoading : loading;

  const refreshActiveTab = async () => {
    if (activeTab === 'clients') {
      await loadClients();
      return;
    }
    if (activeTab === 'config') {
      await loadConfig();
      return;
    }
    await load();
  };

  const reviewReset = () => {
    const timestamp = parseLocalDateTime(resetTime);
    if (!resetTopic) {
      setValidationError(() => t('Select a topic before resetting offsets.'));
      return;
    }
    if (timestamp === null) {
      setValidationError(() => t('Select a valid reset time.'));
      return;
    }
    setValidationError(null);
    setConfirmOpen(true);
  };

  const resetOffsets = async () => {
    const resetTimestamp = parseLocalDateTime(resetTime);
    if (resetTimestamp === null) {
      setValidationError(() => t('Select a valid reset time.'));
      setConfirmOpen(false);
      return;
    }
    const operationToken = ++resetOperationToken.current;
    const operationGroup = group;
    const operationTopic = resetTopic;
    setResetting(true);
    try {
      await consumerApi.resetOffset(operationGroup, {
        topic: operationTopic,
        resetTimestamp,
        force: forceReset
      });
      if (operationToken !== resetOperationToken.current || currentGroupRef.current !== operationGroup) return;
      setConfirmOpen(false);
      setNotice(() => t('Offsets reset for {operationGroup} on {operationTopic}.', { operationGroup, operationTopic }));
      await load();
    } catch (requestError) {
      if (operationToken !== resetOperationToken.current || currentGroupRef.current !== operationGroup) return;
      setConfirmOpen(false);
      setValidationError(() => userErrorMessage(requestError, t('Unable to reset offsets.')));
    } finally {
      if (operationToken === resetOperationToken.current && currentGroupRef.current === operationGroup) {
        setResetting(false);
      }
    }
  };

  if (loading && !progress) return <LoadingState label={t('Loading consumer workspace')} />;
  if (error && !progress) return <ErrorState message={error} onRetry={() => void load()} />;

  return (
    <div className="entity-detail-content consumer-detail-content">
      {notice ? <div className="notice notice-success" role="status">{notice}</div> : null}
      {!loading && error && progress ? (
        <ErrorState message={error} onRetry={() => void load()} retryLabel={t('Retry workspace refresh')} />
      ) : null}

      <Tabs value={activeTab} onValueChange={(value) => setActiveTab(value as typeof activeTab)}>
        <div className="consumer-detail-tab-bar">
          <TabsList aria-label={t('Consumer detail sections')}>
            <TabsTrigger value="overview">{t('Overview')}</TabsTrigger>
            <TabsTrigger value="clients">{t('Clients')}</TabsTrigger>
            <TabsTrigger value="progress">{t('Progress')}</TabsTrigger>
            <TabsTrigger value="config">{t('Configuration')}</TabsTrigger>
            <TabsTrigger value="reset">{t('Reset offset')}</TabsTrigger>
          </TabsList>
          <div className="consumer-detail-refresh-control">
            <RefreshButton refreshing={refreshing} onRefresh={() => void refreshActiveTab()} />
          </div>
        </div>

        <TabsContent value="overview">
          <div className="metric-grid entity-detail-metrics">
            <MetricCard label={t('Topics')} value={progress?.topicCount ?? 0} detail={t('Tracked by queue progress')} icon={<ListChecks size={18} />} />
            <MetricCard label={t('Total lag')} value={progress?.totalDiff ?? summary?.diffTotal ?? 0} detail={t('Aggregate offset difference')} icon={<RotateCcw size={18} />} accent="amber" />
            <MetricCard label={t('Connections')} value={summary?.connectionCount ?? 0} detail={t('Consumer group summary')} icon={<Users size={18} />} accent="blue" />
            <MetricCard label="TPS" value={summary?.consumeTps ?? 0} detail={t('Reported consume throughput')} icon={<RadioTower size={18} />} accent="cyan" />
          </div>
          <dl className="entity-description-grid" data-surface="panel">
            <div><dt>{t('Consumer group')}</dt><dd className="mono">{summary?.group ?? group}</dd></div>
            <div><dt>{t('Category')}</dt><dd>{summary?.category ?? '-'}</dd></div>
            <div><dt>{t('Consume type')}</dt><dd>{normalizeConsumerValue(summary?.consumeType ?? '')}</dd></div>
            <div><dt>{t('Message model')}</dt><dd>{normalizeConsumerValue(summary?.messageModel ?? '')}</dd></div>
            <div><dt>{t('Version')}</dt><dd>{summary?.versionDesc ?? '-'}</dd></div>
            <div><dt>{t('Brokers')}</dt><dd className="mono">{summary?.brokerNames.join(', ') ?? '-'}</dd></div>
          </dl>
        </TabsContent>

        <TabsContent value="clients">
          {clientsLoading ? <LoadingState label={t('Loading clients')} /> : null}
          {clientsError ? <ErrorState message={clientsError} onRetry={() => void loadClients()} /> : null}
          {connections ? (
            <>
              <dl className="entity-description-grid" data-surface="panel">
                <div><dt>{t('Consume type')}</dt><dd>{normalizeConsumerValue(connections.consumeType)}</dd></div>
                <div><dt>{t('Message model')}</dt><dd>{normalizeConsumerValue(connections.messageModel)}</dd></div>
                <div><dt>{t('Consume from')}</dt><dd>{connections.consumeFromWhere}</dd></div>
              </dl>
              <section className="consumer-resource-section">
                <h3>{t('Client connections')}</h3>
                <AppDataTable
                  ariaLabel={t('Consumer connections')}
                  rows={connections.connections}
                  columns={connectionColumns}
                  getRowId={(row) => row.clientId}
                  page={1}
                  pageSize={Math.max(connections.connections.length, 1)}
                  total={connections.connections.length}
                  onPageChange={() => undefined}
                  emptyTitle={t('No client connections')}
                  emptyDetail={t('This group has no connected clients in the current response.')}
                />
              </section>
              <section className="consumer-resource-section">
                <h3>{t('Subscriptions')}</h3>
                <AppDataTable
                  ariaLabel={t('Consumer subscriptions')}
                  rows={connections.subscriptions}
                  columns={subscriptionColumns}
                  getRowId={(row) => row.topic}
                  page={1}
                  pageSize={Math.max(connections.subscriptions.length, 1)}
                  total={connections.subscriptions.length}
                  onPageChange={() => undefined}
                  emptyTitle={t('No subscriptions')}
                  emptyDetail={t('This group has no subscription entries in the current response.')}
                />
              </section>
            </>
          ) : null}
        </TabsContent>

        <TabsContent value="progress">
          {topics.length === 0 ? (
            <div className="notice notice-neutral" role="status">{t('No Topic progress is currently reported for this group.')}</div>
          ) : null}
          {topics.map((topic) => (
            <section key={topic.topic} className="consumer-progress-section">
              <header>
                <h3>{topic.topic}</h3>
                <span>{t('Lag')} {topic.diffTotal}</span>
              </header>
              <AppDataTable
                ariaLabel={t('Progress for {topic}', { topic: topic.topic })}
                rows={topic.queues}
                columns={queueColumns}
                getRowId={(row) => `${topic.topic}:${row.brokerName}:${row.queueId}`}
                page={1}
                pageSize={Math.max(topic.queues.length, 1)}
                total={topic.queues.length}
                onPageChange={() => undefined}
                emptyTitle={t('No queue progress')}
                emptyDetail={t('This Topic has no queue offset entries in the current response.')}
              />
            </section>
          ))}
        </TabsContent>

        <TabsContent value="config">
          {configLoading ? <LoadingState label={t('Loading configuration')} /> : null}
          {configError ? <ErrorState message={configError} onRetry={() => void loadConfig()} /> : null}
          {config ? (
            <>
              {config.inconsistentFields.length > 0 ? (
                <div className="notice notice-warning" role="alert">
                  {config.inconsistentFields.length} {t('fields differ across brokers.')}</div>
              ) : null}
              <section className="consumer-configuration-summary" aria-labelledby="effective-configuration-heading">
                <header className="consumer-configuration-heading">
                  <div>
                    <h3 id="effective-configuration-heading">{t('Effective settings')}</h3>
                    <p>{t('The values currently shared across the selected brokers.')}</p>
                  </div>
                  <span className="consumer-configuration-count">{config.targets.length} {config.targets.length === 1 ? t('broker') : t('brokers')}</span>
                </header>
                <dl className="entity-description-grid" data-surface="panel">
                  <div><dt>{t('Effective retry queues')}</dt><dd>{config.effective?.retryQueueNums ?? '-'}</dd></div>
                  <div><dt>{t('Effective max retries')}</dt><dd>{config.effective?.retryMaxTimes ?? '-'}</dd></div>
                  <div><dt>{t('Consume timeout')}</dt><dd>{config.effective?.consumeTimeoutMinute ?? '-'}</dd></div>
                  <div><dt>{t('Consume enabled')}</dt><dd>{config.effective?.consumeEnable ?? false ? t('Yes') : t('No')}</dd></div>
                </dl>
              </section>
              <section className="consumer-configuration-targets" aria-labelledby="broker-configuration-heading">
                <header className="consumer-configuration-heading">
                  <div>
                    <h3 id="broker-configuration-heading">{t('Broker settings')}</h3>
                    <p>{t('Review the per-broker behavior before making a configuration change.')}</p>
                  </div>
                </header>
                {config.targets.map((target) => <ConsumerConfigurationTargetCard key={target.brokerName} target={target} />)}
              </section>
            </>
          ) : null}
        </TabsContent>

        <TabsContent value="reset">
          <section className="danger-zone consumer-reset-panel">
            <div>
              <h3>{t('Reset consumer offsets')}</h3>
              <p>{t('Choose a time before the messages you want to replay. Selecting the current time moves the group to the queue tail, so no messages or lag will remain.')}</p>
            </div>
            <div className="form-grid consumer-reset-form">
              <div className="field">
                <Label htmlFor="consumer-reset-topic">{t('Topic')}</Label>
                <select
                  id="consumer-reset-topic"
                  className="ui-select-native"
                  value={resetTopic}
                  onChange={(event) => setResetTopic(event.target.value)}
                >
                  {topicOptions.map((topic) => <option key={topic} value={topic}>{topic}</option>)}
                </select>
              </div>
              <div className="field">
                <Label htmlFor="consumer-reset-time">{t('Reset time')}</Label>
                <Input
                  id="consumer-reset-time"
                  type="datetime-local"
                  step="1"
                  value={resetTime}
                  onChange={(event) => setResetTime(event.target.value)}
                />
              </div>
              <label className="compact-check" htmlFor="consumer-force-reset">
                <input
                  id="consumer-force-reset"
                  type="checkbox"
                  checked={forceReset}
                  onChange={(event) => setForceReset(event.target.checked)}
                />{t('Force reset')}</label>
            </div>
            {validationError ? <div className="inline-validation" role="alert">{validationError}</div> : null}
            <Button type="button" variant="destructive" onClick={reviewReset}>
              <RotateCcw size={15} aria-hidden="true" /> {t('Review reset')}</Button>
          </section>
        </TabsContent>
      </Tabs>

      <AlertDialog open={confirmOpen} onOpenChange={setConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogTitle>{t('Reset consumer offset?')}</AlertDialogTitle>
          <AlertDialogDescription>{t(forceReset ? 'Reset {group} on {topic} to {time} with force enabled?' : 'Reset {group} on {topic} to {time}?', { group, topic: resetTopic, time: formatResetTime(resetTime) })}
          </AlertDialogDescription>
          <div className="ui-alert-dialog-actions">
            <AlertDialogCancel disabled={resetting}>{t('Cancel')}</AlertDialogCancel>
            <AlertDialogAction
              disabled={resetting}
              onClick={(event) => {
                event.preventDefault();
                void resetOffsets();
              }}
            >
              {resetting ? t('Resetting') : t('Confirm reset')}
            </AlertDialogAction>
          </div>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}

function formatTimestamp(value: number): string {
  if (!value) return '-';
  return new Date(value).toLocaleString(getFormatLocale());
}

function formatResetTime(value: string): string {
  const timestamp = parseLocalDateTime(value);
  return timestamp === null ? t('the selected local time') : new Date(timestamp).toLocaleString(getFormatLocale());
}

interface ConsumerConfigurationTargetCardProps {
  target: ConsumerConfigTarget;
}

function ConsumerConfigurationTargetCard({ target }: ConsumerConfigurationTargetCardProps) {
  const retryPolicy = describeRetryPolicy(target.config?.groupRetryPolicyJson);

  return (
    <article className="consumer-configuration-target" data-surface="panel">
      <header className="consumer-configuration-target-header">
        <div>
          <h4>{target.brokerName}</h4>
          {target.brokerAddress ? <code>{target.brokerAddress}</code> : null}
        </div>
        <StatusBadge
          status={target.error ? t('Unavailable') : target.config ? t('Configured') : t('Not reported')}
          tone={target.error ? 'danger' : target.config ? 'success' : 'neutral'}
        />
      </header>
      {target.error ? <div className="notice notice-danger" role="alert">{target.error.code}: {target.error.message}</div> : null}
      {target.config ? (
        <>
          <div className="consumer-configuration-groups">
            <ConsumerConfigurationGroup title={t('Consumption')} fields={consumptionFields(target.config)} />
            <ConsumerConfigurationGroup title={t('Retry and routing')} fields={retryAndRoutingFields(target.config)} />
          </div>
          <details className="consumer-retry-policy">
            <summary>
              <span>{t('Retry policy')}</span>
              <span>{retryPolicy.summary}</span>
            </summary>
            <pre>{retryPolicy.content}</pre>
          </details>
        </>
      ) : (
        <p className="consumer-configuration-unavailable">{t('No configuration was reported by this broker.')}</p>
      )}
      {target.subscriptionTopics.length > 0 ? (
        <section className="consumer-configuration-subscriptions" aria-label={t('Subscriptions on {brokerName}', { brokerName: target.brokerName })}>
          <h5>{t('Subscriptions')}</h5>
          <div>
            {target.subscriptionTopics.map((topic) => <span key={topic} className="consumer-configuration-topic">{topic}</span>)}
          </div>
        </section>
      ) : null}
      {target.attributes.length > 0 ? (
        <details className="consumer-configuration-attributes">
          <summary>{t('Additional attributes ·')} {target.attributes.length}</summary>
          <dl>
            {target.attributes.map((attribute) => (
              <div key={attribute.key}>
                <dt>{attribute.key}</dt>
                <dd title={attribute.value}>{attribute.value || '-'}</dd>
              </div>
            ))}
          </dl>
        </details>
      ) : null}
    </article>
  );
}

interface ConsumerConfigurationGroupProps {
  title: string;
  fields: ConsumerConfigurationField[];
}

interface ConsumerConfigurationField {
  label: string;
  value: string | number;
  mono?: boolean;
}

function ConsumerConfigurationGroup({ title, fields }: ConsumerConfigurationGroupProps) {
  return (
    <section className="consumer-configuration-group">
      <h5>{title}</h5>
      <dl className="consumer-configuration-field-grid">
        {fields.map((field) => (
          <div key={field.label}>
            <dt>{field.label}</dt>
            <dd className={field.mono ? 'mono' : undefined}>{field.value}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

function consumptionFields(config: ConsumerConfigValue): ConsumerConfigurationField[] {
  return [
    { label: t('Consume enabled'), value: config.consumeEnable ? t('Yes') : t('No') },
    { label: t('Start from minimum offset'), value: config.consumeFromMinEnable ? t('Yes') : t('No') },
    { label: t('Broadcast consumption'), value: config.consumeBroadcastEnable ? t('Yes') : t('No') },
    { label: t('Orderly consumption'), value: config.consumeMessageOrderly ? t('Yes') : t('No') },
    { label: t('Notify consumer IDs changed'), value: config.notifyConsumerIdsChangedEnable ? t('Yes') : t('No') }
  ];
}

function retryAndRoutingFields(config: ConsumerConfigValue): ConsumerConfigurationField[] {
  return [
    { label: t('Retry queues'), value: config.retryQueueNums },
    { label: t('Maximum retries'), value: config.retryMaxTimes },
    { label: t('Consume timeout'), value: `${config.consumeTimeoutMinute} min` },
    { label: t('Broker ID'), value: config.brokerId, mono: true },
    { label: t('Slow consumer broker'), value: config.whichBrokerWhenConsumeSlowly, mono: true },
    { label: t('Group system flag'), value: config.groupSysFlag, mono: true }
  ];
}

function describeRetryPolicy(value: string | undefined): { summary: string; content: string } {
  if (!value) return { summary: t('No policy reported'), content: t('No retry policy was reported.') };

  try {
    const parsed: unknown = JSON.parse(value);
    const policy = isRecord(parsed) && isRecord(parsed.retryPolicy) ? parsed.retryPolicy : undefined;
    const type = readString(policy?.type) ?? readString(isRecord(parsed) ? parsed.type : undefined);
    const intervals = Array.isArray(policy?.next) ? policy.next.length : undefined;
    const summary = [type, intervals === undefined ? undefined : t('{count} retry intervals', { count: intervals })]
      .filter((part): part is string => Boolean(part))
      .join(' · ');

    return {
      summary: summary || t('Configured JSON policy'),
      content: JSON.stringify(parsed, null, 2)
    };
  } catch {
    return { summary: t('Raw policy value'), content: value };
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readString(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() ? value : undefined;
}
